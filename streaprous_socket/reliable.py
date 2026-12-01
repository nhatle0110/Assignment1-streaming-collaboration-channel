"""
streaprous_socket.reliable
~~~~~~~~~~~~~~~~~~~~~~~~~~

Reliable, ordered streams over UDP: one ReliableConnection per CCP connection.
Course references are to Kurose & Ross, chapter 3.

Reliability: Selective Repeat (3.4.4)
    Every DATA packet gets the next sequence number. The receiver accepts packets
    in its window [rcv_base, rcv_base + N - 1] and ACKs each one individually.
    An ACK packet reports the whole receive window: rcv_base (every packet before
    it has arrived, like TCP's cumulative ACK) and ACK(n) for each packet received
    above it. So a lost ACK packet does no harm: the next one repeats it all.
    The sender has a timer per packet and resends only the packets that are
    missing, with the SAME sequence number. Like TCP fast retransmit (3.5.4), a
    packet is also resent early once 3 packets sent after it have been ACKed.
    After MAX_RETRIES resends of one packet the connection has failed.

Timeout (3.5.3)
    EstimatedRTT = 0.875 EstimatedRTT + 0.125 SampleRTT
    DevRTT       = 0.75 DevRTT + 0.25 |SampleRTT - EstimatedRTT|
    TimeoutInterval = EstimatedRTT + 4 DevRTT. After a timeout the interval is
    doubled; as soon as an ACK acknowledges new data it is computed again from
    EstimatedRTT and DevRTT. Samples come only from packets sent once (Karn): a
    resent packet keeps its sequence number, so its ACK could belong to either
    transmission.

Flow control (3.5.5) and the windows
    Each ACK carries rwnd = the free space of the receive buffer, in segments:
      rwnd = (RcvBuffer - bytes waiting for a gap) / segment size
    (the bytes waiting are those the streams hold until a missing segment
    arrives; the server's relay lowers rwnd further while a receiver is behind).
    The sender sends a new packet only while
      packets in flight (sent, not ACKed) < min(cwnd, rwnd)   flow + congestion control
      and its seq < send_base + N                             Selective Repeat window
    With rwnd = 0 it still keeps one packet in flight, so it learns when the
    window opens again.

Congestion control (3.7): slow start, then TCP CUBIC
    cwnd + 1 per ACK while cwnd < ssthresh (doubles every RTT). Then cwnd grows
    towards W(t) = C (t - K)^3 + Wmax, where Wmax is the cwnd at the last loss
    and K the time at which the curve is back at Wmax, but never slower than
    AIMD's additive increase (+1 packet per RTT, i.e. +1/cwnd per ACK). Fast
    retransmit: Wmax = cwnd, cwnd = ssthresh = 0.7 cwnd. Timeout: cwnd = 1,
    slow start again.

Streams (as in QUIC, 3.8)
    A DATA packet carries (stream_id, offset). It is handed to its stream as soon
    as it arrives, in any order; each stream puts its own bytes back in order.
    So a lost chat packet never delays a file and the other way round.
"""
from collections import deque
from dataclasses import dataclass

from .wire import (FIN, RCV_BUFFER, SEGMENT_SIZE, PacketType, decode_ack,
                   decode_data, encode_ack, encode_data)

WINDOW = RCV_BUFFER // SEGMENT_SIZE   # N = 64: Selective Repeat window, the largest rwnd
MAX_RETRIES = 8
FAST_RETRANSMIT = 3        # ACKs of later packets that make a packet "lost"
INITIAL_TIMEOUT = 1.0
MIN_TIMEOUT = 0.2
MAX_TIMEOUT = 4.0
CUBIC_C = 0.4              # C and beta: the values of RFC 8312, which the textbook cites
CUBIC_BETA = 0.7


class ConnectionFailed(ConnectionError):
    """One packet was resent MAX_RETRIES times without an ACK."""


@dataclass
class Outgoing:
    type: PacketType
    seq: int
    payload: bytes
    flags: int = 0


@dataclass(eq=False)
class Segment:
    seq: int
    stream_id: int
    offset: int
    data: bytes
    fin: bool
    sent_at: float = 0.0
    sent_order: int = 0     # position among all transmissions (a burst shares one sent_at)
    retries: int = 0
    later_acks: int = 0     # ACKs of packets sent after this one (fast retransmit)


class Cubic:
    """The congestion window, in packets."""

    def __init__(self):
        self.cwnd = 1.0
        self.ssthresh = WINDOW
        self.w_max = WINDOW
        self.epoch = None       # start of the current CUBIC curve; None in slow start
        self.k = 0.0

    def on_ack(self, now):
        if self.cwnd < self.ssthresh:
            self.cwnd += 1                                  # slow start
        else:
            if self.epoch is None:                          # slow start just ended
                self._start_curve(now)
            target = CUBIC_C * (now - self.epoch - self.k) ** 3 + self.w_max
            # At most +50 % per RTT (RFC 9438), also after a long pause without ACKs.
            target = min(target, 1.5 * self.cwnd)
            self.cwnd += max(target - self.cwnd, 1.0) / self.cwnd     # at least AIMD
        self.cwnd = min(self.cwnd, WINDOW)

    def on_fast_retransmit(self, now):
        self.w_max = self.cwnd
        self.cwnd = self.ssthresh = max(2.0, self.cwnd * CUBIC_BETA)
        self._start_curve(now)

    def _start_curve(self, now):
        """Start W(t) at current cwnd; K is time to reach Wmax again."""
        self.epoch = now
        self.k = (max(0.0, self.w_max - self.cwnd) / CUBIC_C) ** (1 / 3)

    def on_timeout(self):
        self.w_max = self.cwnd
        self.ssthresh = max(2.0, self.cwnd * CUBIC_BETA)
        self.cwnd = 1.0
        self.epoch = None


class ReliableConnection:
    """Both directions of one connection. Not thread-safe: one thread uses it."""

    def __init__(self, on_stream_data, buffered_bytes):
        self._deliver = on_stream_data
        self._buffered_bytes = buffered_bytes
        # sender
        self.next_seq = 1
        self.in_flight = {}             # seq -> Segment, sent and not yet ACKed
        self._lost = []                 # Segments to resend at the next poll
        self.peer_rwnd = WINDOW
        self.cubic = Cubic()
        self._recovery_seq = 0          # next_seq when cwnd was last cut
        self.estimated_rtt = None
        self.dev_rtt = 0.0
        self.timeout = INITIAL_TIMEOUT
        self.sent = self.resent = 0     # DATA packets, for the network panel
        self._transmissions = 0
        self._queues = {}               # stream -> deque of (offset, data, fin) to send
        self._sources = {}              # stream -> iterator of (offset, data, fin), a file
        self._next_offset = {}
        self._acked_bytes = {}
        # receiver
        self.rcv_base = 1
        self._received = set()          # seqs > rcv_base already received
        self._ack_due = False           # DATA arrived since our last ACK
        self.rwnd_limit = WINDOW        # upper bound of our rwnd; the server's relay lowers it

    # ---- what the application sends ----

    def send_stream(self, stream_id, data):
        """Append bytes to a stream, cut into segments."""
        queue = self._queues.setdefault(stream_id, deque())
        offset = self._next_offset.get(stream_id, 0)
        for start in range(0, len(data), SEGMENT_SIZE):
            queue.append((offset, data[start:start + SEGMENT_SIZE], False))
            offset += min(SEGMENT_SIZE, len(data) - start)
        self._next_offset[stream_id] = offset

    def enqueue_segment(self, stream_id, offset, data, fin):
        """Queue a segment at a given offset (the server relaying a file)."""
        self._queues.setdefault(stream_id, deque()).append((offset, data, fin))

    def attach_source(self, stream_id, segments):
        """Send a file from an iterator of (offset, data, fin), read only as the window opens."""
        self._sources[stream_id] = segments

    def cancel_stream(self, stream_id):
        self._queues.pop(stream_id, None)
        self._sources.pop(stream_id, None)

    def _next_segment(self):
        """The next new segment: queued bytes, else the next block of a file, from the
        lowest stream first (control 0, chat 1, then files), or None."""
        for stream_id in sorted(self._queues.keys() | self._sources.keys()):
            if self._queues.get(stream_id):
                offset, data, fin = self._queues[stream_id].popleft()
            elif stream_id in self._sources:
                offset, data, fin = next(self._sources[stream_id], (None, None, None))
                if data is None:
                    del self._sources[stream_id]
                    continue
            else:
                continue
            self.next_seq += 1
            return Segment(self.next_seq - 1, stream_id, offset, data, fin)
        return None

    def attach_source(self, stream_id, segments):
        """Send a file from an iterator of (offset, data, fin), read only as the window opens."""
        self._sources[stream_id] = segments

    def queued_segments(self, stream_id):
        return len(self._queues.get(stream_id, ()))

    def acked_bytes(self, stream_id):
        return self._acked_bytes.get(stream_id, 0)

    def stream_pending(self, stream_id):
        """True while the stream still has data queued, unread or unACKed."""
        return (bool(self._queues.get(stream_id)) or stream_id in self._sources
                or any(s.stream_id == stream_id for s in self.in_flight.values()))

    # ---- receiving ----

    def receive_window(self):
        """The rwnd we advertise: free receive buffer, in segments (flow control)."""
        free = (RCV_BUFFER - self._buffered_bytes()) // SEGMENT_SIZE
        return max(0, min(self.rwnd_limit, free))

    def _window_open(self):
        """May a NEW packet be sent? All three windows must allow it."""
        send_base = min(self.in_flight, default=self.next_seq)
        allowed = min(int(self.cubic.cwnd), self.peer_rwnd)   # congestion, flow control
        return (len(self.in_flight) < max(1, allowed)          # rwnd = 0: still probe with 1
                and self.next_seq < send_base + WINDOW)        # Selective Repeat window

    def on_packet(self, ptype, seq, flags, payload, now):
        """Feed a decrypted DATA or ACK packet."""
        if ptype is PacketType.ACK:
            self._on_ack(*decode_ack(payload), now)
            return
        if seq >= self.rcv_base + WINDOW or seq < self.rcv_base - WINDOW:
            return                                  # outside the window: ignore
        self._ack_due = True                        # ACK it, also if it is a duplicate
        if seq < self.rcv_base or seq in self._received:
            return                                  # duplicate: already delivered
        self._received.add(seq)
        while self.rcv_base in self._received:      # slide the receive window
            self._received.remove(self.rcv_base)
            self.rcv_base += 1
        self._deliver(*decode_data(payload), bool(flags & FIN))

    def _on_ack(self, rwnd, rcv_base, seqs, now):
        self.peer_rwnd = rwnd                       # flow control: the peer's free buffer
        acked = [seq for seq in self.in_flight if seq < rcv_base] + list(seqs)
        for seq in acked:
            segment = self.in_flight.pop(seq, None)   # reliability: no resend for this one
            if segment is None:
                continue                            # ACKed before
            if segment.retries == 0:                # timeout: Karn's rule
                self._sample_rtt(now - segment.sent_at)
            self._reset_timeout()
            self._acked_bytes[segment.stream_id] = self.acked_bytes(segment.stream_id) + len(segment.data)
            self.cubic.on_ack(now)                  # congestion control: grow cwnd
            for other in self.in_flight.values():   # fast retransmit: count later ACKs
                if other.sent_order < segment.sent_order:
                    other.later_acks += 1
        lost = [s for s in self.in_flight.values()
                if s.later_acks >= FAST_RETRANSMIT and s not in self._lost]
        if lost:
            self._lost += lost                      # resent at the next poll
            self._congestion_event(lost, now, timeout=False)

    def _sample_rtt(self, sample):
        if self.estimated_rtt is None:
            self.estimated_rtt, self.dev_rtt = sample, sample / 2
        else:
            self.dev_rtt = 0.75 * self.dev_rtt + 0.25 * abs(sample - self.estimated_rtt)
            self.estimated_rtt = 0.875 * self.estimated_rtt + 0.125 * sample

    def _reset_timeout(self):
        """New data was ACKed: back from the doubled interval to EstimatedRTT + 4 DevRTT."""
        if self.estimated_rtt is not None:
            self.timeout = min(MAX_TIMEOUT, max(MIN_TIMEOUT, self.estimated_rtt + 4 * self.dev_rtt))

    def receive_window(self):
        """The rwnd we advertise: free receive buffer, in segments (flow control)."""
        free = (RCV_BUFFER - self._buffered_bytes()) // SEGMENT_SIZE
        return max(0, min(self.rwnd_limit, free))

    def _congestion_event(self, lost, now, timeout):
        """Cut cwnd once per loss event: not again for packets sent before the last cut."""
        if max(s.seq for s in lost) < self._recovery_seq:
            return
        self._recovery_seq = self.next_seq
        if timeout:
            self.cubic.on_timeout()
        else:
            self.cubic.on_fast_retransmit(now)

    # ---- sending ----

    def poll(self, now):
        """Packets to send now: resends, new DATA (lowest stream first), then ACKs.
        Raises ConnectionFailed when a packet has been resent MAX_RETRIES times."""
        out = []
        expired = [s for s in self.in_flight.values()
                   if now - s.sent_at >= self.timeout and s not in self._lost]
        if expired:
            self.timeout = min(MAX_TIMEOUT, self.timeout * 2)
            self._congestion_event(expired, now, timeout=True)
        lost = [s for s in self._lost if s.seq in self.in_flight]   # not ACKed meanwhile
        for segment in lost + expired:
            if segment.retries == MAX_RETRIES:
                raise ConnectionFailed("no ACK after %d resends" % MAX_RETRIES)
            segment.retries += 1
            self.resent += 1
            out.append(self._transmit(segment, now))
        self._lost = []

        while self._window_open():
            segment = self._next_segment()
            if segment is None:
                break
            self.in_flight[segment.seq] = segment
            self.sent += 1
            out.append(self._transmit(segment, now))

        if self._ack_due:
            self._ack_due = False
            out.append(Outgoing(PacketType.ACK, 0,
                                encode_ack(self.receive_window(), self.rcv_base, sorted(self._received))))
        return out

    def _window_open(self):
        """May a NEW packet be sent? All three windows must allow it."""
        send_base = min(self.in_flight, default=self.next_seq)
        allowed = min(int(self.cubic.cwnd), self.peer_rwnd)   # congestion, flow control
        return (len(self.in_flight) < max(1, allowed)          # rwnd = 0: still probe with 1
                and self.next_seq < send_base + WINDOW)        # Selective Repeat window

    def _next_segment(self):
        """The next new segment: queued bytes, else the next block of a file, from the
        lowest stream first (control 0, chat 1, then files), or None."""
        for stream_id in sorted(self._queues.keys() | self._sources.keys()):
            if self._queues.get(stream_id):
                offset, data, fin = self._queues[stream_id].popleft()
            elif stream_id in self._sources:
                offset, data, fin = next(self._sources[stream_id], (None, None, None))
                if data is None:
                    del self._sources[stream_id]
                    continue
            else:
                continue
            self.next_seq += 1
            return Segment(self.next_seq - 1, stream_id, offset, data, fin)
        return None

    def _transmit(self, segment, now):
        self._transmissions += 1
        segment.sent_at, segment.sent_order, segment.later_acks = now, self._transmissions, 0
        return Outgoing(PacketType.DATA, segment.seq,
                        encode_data(segment.stream_id, segment.offset, segment.data),
                        FIN if segment.fin else 0)
