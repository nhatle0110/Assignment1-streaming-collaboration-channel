"""
streaprous_socket.reliable  [Shared by 4 members]

- TV1 (Le Minh Nhat): Reliability sender, RTT/TimeoutInterval (3.5.3), Karn, fast retransmit
- TV2 (Minh Quoc):    Congestion control - Slow Start & TCP CUBIC (3.7, RFC 8312)
- TV3 (Vo Minh Tri):  Reliability receiver, ACK, multi-stream scheduling (3.4.4, 3.8)
- TV4 (Member 4):     Flow control - rwnd from RcvBuffer & 3-window check (3.5.5)
"""
from collections import deque
from dataclasses import dataclass

from .wire import (FIN, RCV_BUFFER, SEGMENT_SIZE, PacketType, decode_ack,
                   decode_data, encode_ack, encode_data)

# ---- Constants ----
WINDOW = RCV_BUFFER // SEGMENT_SIZE     # TV4: N = 64 segments
MAX_RETRIES = 8                         # TV1
FAST_RETRANSMIT = 3                     # TV1: 3 later ACKs -> resend early
INITIAL_TIMEOUT = 1.0                   # TV1: TimeoutInterval initial (3.5.3)
MIN_TIMEOUT = 0.2                       # TV1
MAX_TIMEOUT = 4.0                       # TV1
CUBIC_C = 0.4                           # TV2: RFC 8312 (cited in Kurose p. 272)
CUBIC_BETA = 0.7                        # TV2: RFC 8312


# ---- TV1: Data structures ----

class ConnectionFailed(ConnectionError):
    """Raised when one packet exceeds MAX_RETRIES resends."""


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
    sent_order: int = 0
    retries: int = 0
    later_acks: int = 0


# ---- TV2: Congestion control (Slow Start + TCP CUBIC) ----

class Cubic:
    """Congestion window (cwnd) in packets."""

    def __init__(self):
        self.cwnd = 1.0
        self.ssthresh = WINDOW
        self.w_max = WINDOW
        self.epoch = None       # start of CUBIC curve; None during slow start
        self.k = 0.0

    def on_ack(self, now):
        if self.cwnd < self.ssthresh:
            self.cwnd += 1                                  # slow start
        else:
            if self.epoch is None:                          # slow start ended
                self._start_curve(now)
            target = CUBIC_C * (now - self.epoch - self.k) ** 3 + self.w_max
            # Cap growth at +50% per RTT (RFC 9438), also after an idle pause.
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


# ---- Shared transport state machine ----

class ReliableConnection:
    """Selective Repeat + RTT/Timeout + Flow Control + CUBIC + Streams."""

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

    # ---- TV3: Stream queues ----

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

    def cancel_stream(self, stream_id):
        """Drop what is still queued for a stream and its file source."""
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

    # ---- TV4: Flow control & lazy file source helpers ----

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

    # ---- TV3: Receiving DATA / dispatching ACK ----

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

    # ---- TV1 (+ TV2 cwnd / TV4 peer_rwnd): Processing ACKs & RTT ----

    def _on_ack(self, rwnd, rcv_base, seqs, now):
        self.peer_rwnd = rwnd 
        # TODO (TV1): remove ACKed segments from in_flight, Karn sample_rtt, _reset_timeout,
        #             increment later_acks and collect lost (>= FAST_RETRANSMIT)
        # TODO (TV2): call self.cubic.on_ack(now) and _congestion_event(lost, now, timeout=False)

    def _sample_rtt(self, sample):
        # TODO (TV1): EstimatedRTT = 0.875*Est + 0.125*Sample; DevRTT = 0.75*Dev + 0.25*|Sample-Est|
        raise NotImplementedError

    def _reset_timeout(self):
        # TODO (TV1): TimeoutInterval = clamp(EstimatedRTT + 4*DevRTT, MIN_TIMEOUT, MAX_TIMEOUT)
        raise NotImplementedError

    # ---- TV2: Congestion event (cut once per loss burst) ----

    def _congestion_event(self, lost, now, timeout):
        """Cut cwnd once per loss burst; ignore packets sent before the last cut."""
        if max(s.seq for s in lost) < self._recovery_seq:
            return
        self._recovery_seq = self.next_seq
        if timeout:
            self.cubic.on_timeout()
        else:
            self.cubic.on_fast_retransmit(now)

    # ---- Poll loop (TV1 resends, TV4 new data, TV3 ACKs) & transmit (TV1) ----

    def poll(self, now):
        out = []
        # TODO (TV1): check expired -> double timeout, call _congestion_event(timeout=True), resend lost+expired
        while self._window_open():
            segment = self._next_segment()
            if segment is None:
                break
            self.in_flight[segment.seq] = segment
            self.sent += 1
            out.append(self._transmit(segment, now))
        # TODO (TV3): if _ack_due, emit ACK(receive_window(), rcv_base, sorted(_received))
        return out

    def _transmit(self, segment, now):
        # TODO (TV1): stamp sent_at, sent_order, reset later_acks, return Outgoing(DATA)
        raise NotImplementedError
