"""
streaprous_socket.udp_connection
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

The client end of one CCP connection over UDP: the counterpart, for CCP, of
streaprous_raw_connection (which does TCP over a raw IP socket for HTTP).

    conn = Connection(host, port, server_public_key, on_message, on_file_data)
    conn.connect()                      # HELLO / HELLO_ACK, keys derived
    conn.send("AUTH", {...})            # one JSON message on stream 0

One receive thread reads the socket and runs the timers (retransmission,
heartbeat) every TICK seconds. It calls on_message(dict) for every JSON message
from the server, and on_file_data(stream_id, offset, data, fin) for file
segments. When the link ends it calls on_message({"type": "DISCONNECTED", ...}).
"""
import hmac
import secrets
import socket
import threading
import time
import uuid

from .crypto import (HELLO_ACK_SIZE, CryptoError, derive_keys, finished_tag,
                     new_master_secret, seal, unseal)
from .reliable import ConnectionFailed, ReliableConnection
from .wire import (CHAT_STREAM, CONTROL_STREAM, HEARTBEAT_INTERVAL, HEARTBEAT_TIMEOUT,
                   MAX_DATAGRAM, NONCE_SIZE, CloseReason, MessageStream, PacketError,
                   PacketType, decode_message, encode_message, is_file_stream,
                   pack_header, unpack)

TICK = 0.02     # receive timeout, i.e. how often the timers run


def discover_server(port, address="255.255.255.255", attempts=3, timeout=1.0):
    """Broadcast DISCOVER on the LAN; return the IP of the first server that answers."""
    probe = pack_header(PacketType.DISCOVER, 0, 0, 0, 0)
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
        s.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
        s.settimeout(timeout)
        for _ in range(attempts):
            s.sendto(probe, (address, port))
            try:
                data, addr = s.recvfrom(MAX_DATAGRAM)
            except socket.timeout:
                continue
            if data == probe:
                return addr[0]
    raise ConnectionError(f"no CCP server answered a broadcast on port {port}")


class Connection:
    def __init__(self, host, port, server_public_key, on_message, on_file_data):
        self.server = (socket.gethostbyname(host), port)
        self.server_public_key = server_public_key
        self.on_message = on_message
        self.on_file_data = on_file_data
        self.connected = False
        self.connection_id = 0
        self._sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self._lock = threading.RLock()     # the receive thread and the application both send
        self._keys = None
        self._streams = {CONTROL_STREAM: MessageStream(), CHAT_STREAM: MessageStream()}
        self._reliable = ReliableConnection(
            self._on_stream_data, lambda: sum(s.buffered for s in self._streams.values()))
        self._last_recv = self._last_send = time.monotonic()
        self._thread = None

    # ---- handshake and teardown ----

    def connect(self, attempts=5, timeout=1.0):
        """Send HELLO until a HELLO_ACK with a valid "server finished" tag arrives."""
        rc = secrets.token_bytes(NONCE_SIZE)
        master, encrypted_master = new_master_secret(self.server_public_key)
        hello = rc + encrypted_master
        hello = pack_header(PacketType.HELLO, 0, 0, 0, len(hello)) + hello
        self._sock.settimeout(timeout)
        for _ in range(attempts):
            self._sock.sendto(hello, self.server)
            try:
                data, addr = self._sock.recvfrom(MAX_DATAGRAM)
                header, body = unpack(data)
            except (socket.timeout, PacketError):
                continue
            if addr != self.server or header.type is not PacketType.HELLO_ACK \
                    or len(body) != HELLO_ACK_SIZE:
                continue
            rs, tag = body[:NONCE_SIZE], body[NONCE_SIZE:]
            keys = derive_keys(master, rc, rs, is_server=False)
            if not hmac.compare_digest(tag, finished_tag(keys, rc, rs)):
                continue                       # not the server whose public key we have
            self._keys, self.connection_id, self.connected = keys, header.connection_id, True
            self._last_recv = time.monotonic()
            self._thread = threading.Thread(target=self._receive_loop, daemon=True)
            self._thread.start()
            return
        self._sock.close()
        raise ConnectionError(f"no valid HELLO_ACK from {self.server[0]}:{self.server[1]}")

    def close(self, reason=CloseReason.NORMAL):
        """Send CLOSE, stop the receive thread, release the socket."""
        with self._lock:
            if self.connected:
                self._send(PacketType.CLOSE, bytes([reason]))
            self.connected = False
        if self._thread is not threading.current_thread():   # close() may come from on_message
            self._thread.join()
        self._sock.close()

    # ---- used by the application ----

    def send(self, msg_type, payload, stream=CONTROL_STREAM, msg_id=None):
        """Queue one JSON message on stream 0 (control) or 1 (chat); return its id."""
        msg_id = msg_id or uuid.uuid4().hex
        with self._lock:
            if not self.connected:
                raise ConnectionError("not connected")
            self._reliable.send_stream(stream, encode_message(msg_type, payload, msg_id))
            self._flush()
        return msg_id

    def send_chat(self, msg_type, payload):
        return self.send(msg_type, payload, CHAT_STREAM)

    def send_file(self, stream_id, segments):
        """Send a file stream from an iterator of (offset, data, fin)."""
        with self._lock:
            self._reliable.attach_source(stream_id, segments)
            self._flush()

    def cancel_stream(self, stream_id):
        with self._lock:
            self._reliable.cancel_stream(stream_id)

    def send_progress(self, stream_id):
        """(bytes the server has ACKed, still sending?) for an outgoing file."""
        with self._lock:
            return (self._reliable.acked_bytes(stream_id),
                    self._reliable.stream_pending(stream_id))

    def stats(self):
        """Values for the network status panel."""
        with self._lock:
            r = self._reliable
            return {"rtt_ms": None if r.estimated_rtt is None else r.estimated_rtt * 1000,
                    "resent": r.resent / r.sent if r.sent else 0.0,
                    "cwnd": round(r.cubic.cwnd, 1), "timeout_ms": r.timeout * 1000}

    # ---- receive thread ----

    def _receive_loop(self):
        self._sock.settimeout(TICK)
        reason = "closed"
        while self.connected:
            try:
                data, addr = self._sock.recvfrom(MAX_DATAGRAM)
            except socket.timeout:
                data, addr = None, None
            except OSError:                    # the socket was closed by close()
                break
            with self._lock:
                if addr == self.server and not self._on_datagram(data):
                    reason = "closed by server"
                    break
                reason = self._on_tick()
                if reason:
                    self._send(PacketType.CLOSE, bytes([CloseReason.TIMEOUT]))
                    break
        if self.connected:
            self.connected = False
            self.on_message({"type": "DISCONNECTED", "payload": {"reason": reason}})

    def _on_datagram(self, data):
        """Handle one datagram from the server; False if it closed the connection."""
        try:
            header, body = unpack(data)
            payload = unseal(self._keys, header, body)
        except (PacketError, CryptoError):
            return True                        # not for us, forged, or a stray HELLO_ACK
        self._last_recv = time.monotonic()
        if header.type is PacketType.CLOSE:
            return False
        if header.type is PacketType.PING:
            self._send(PacketType.PONG)
        elif header.type in (PacketType.DATA, PacketType.ACK):
            self._reliable.on_packet(header.type, header.seq, header.flags, payload,
                                     time.monotonic())
        return True

    def _on_tick(self):
        """Timers. Returns why the link is dead, or None."""
        now = time.monotonic()
        try:
            self._flush()
        except ConnectionFailed:
            return "server not responding"
        if now - self._last_recv > HEARTBEAT_TIMEOUT:
            return "server not responding"
        if now - self._last_send > HEARTBEAT_INTERVAL:
            self._send(PacketType.PING)
        return None

    def _on_stream_data(self, stream_id, offset, data, fin):
        """ReliableConnection callback: a new DATA segment."""
        if is_file_stream(stream_id):
            self.on_file_data(stream_id, offset, data, fin)
            return
        for frame in self._streams[stream_id].feed(offset, data):
            self.on_message(decode_message(frame))

    # ---- sending (lock held) ----

    def _flush(self):
        for p in self._reliable.poll(time.monotonic()):
            self._send(p.type, p.payload, p.flags, p.seq)

    def _send(self, ptype, payload=b"", flags=0, seq=0):
        try:
            self._sock.sendto(seal(self._keys, ptype, flags, self.connection_id, seq, payload),
                              self.server)
        except OSError:
            return          # e.g. network unreachable: same as a lost packet, resent later
        self._last_send = time.monotonic()
