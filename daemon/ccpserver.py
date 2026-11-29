"""
daemon.ccpserver
~~~~~~~~~~~~~~~~

The central CCP server: one UDP socket for every client. What the JSON messages
mean (login, chat, files) is in daemon.chatservice; this module is the packet side.

Threads, as in the StreapRous packet dispatcher and the Lab's "one thread per client":
  * dispatcher (serve_forever): recvfrom() only. A HELLO creates a session and
    its thread; every other datagram is put in the inbox of its session, found
    by connection_id and checked against the sender's address.
  * one thread per session (_run_session): takes datagrams and work from its
    inbox, decrypts, runs the Selective Repeat logic and the message handlers,
    sends, and runs the timers (retransmission, heartbeat, login deadline).
Only a session's own thread touches its ReliableConnection. A handler that must
send to another user posts the send into that user's inbox (session.post). So no
thread ever waits for another session's lock, and there is nothing to deadlock.
"""
import argparse
import itertools
import logging
import os
import queue
import secrets
import socket
import threading
import time

from streaprous_socket.crypto import (HELLO_SIZE, CryptoError, create_server_key,
                                      derive_keys, finished_tag, load_private_key,
                                      open_master_secret, seal, unseal)
from streaprous_socket.reliable import ConnectionFailed
from streaprous_socket.wire import (AUTH_DEADLINE, CHAT_STREAM, CONTROL_STREAM,
                                    HEARTBEAT_INTERVAL, HEARTBEAT_TIMEOUT, NONCE_SIZE,
                                    CloseReason, MessageStream, PacketError,
                                    PacketType, encode_message, is_file_stream,
                                    pack_header, unpack)

from .chatservice import ChatService
from .sessions import Session, SessionTable
from .users import UserStore

log = logging.getLogger("ccp.server")

TICK = 0.02            # a session thread wakes up at least this often for its timers
MAX_INBOX = 512        # datagrams waiting for one session; beyond that they are dropped


class CcpServer:
    def __init__(self, host, port, users, private_key):
        self.sessions = SessionTable()
        self.chat = ChatService(self, users)
        self._private_key = private_key
        self._msg_ids = itertools.count(1)
        self._stop = threading.Event()
        self._sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self._sock.bind((host, port))
        self._sock.settimeout(1.0)
        log.info("listening on udp://%s:%d", *self._sock.getsockname())

    # ---- dispatcher ----

    def serve_forever(self):
        while not self._stop.is_set():
            try:
                data, addr = self._sock.recvfrom(65535)
                header, body = unpack(data)
            except (socket.timeout, PacketError):
                continue
            except ConnectionResetError:
                continue        # Windows reports an ICMP port-unreachable as a reset
            if header.type is PacketType.DISCOVER:
                self._sock.sendto(data, addr)            # same size: no amplification
            elif header.type is PacketType.HELLO:
                self._on_hello(body, addr)
            else:
                session = self.sessions.lookup(header.connection_id, addr)
                if session is not None and session.inbox.qsize() < MAX_INBOX:
                    session.post((header, body))

    def _on_hello(self, body, addr):
        if len(body) != HELLO_SIZE:
            return
        rc, encrypted_master = body[:NONCE_SIZE], body[NONCE_SIZE:]
        session = self.sessions.by_address(addr)
        if session is not None and session.rc == rc:     # our HELLO_ACK was lost
            self._sock.sendto(session.hello_ack, addr)
            return
        try:
            master = open_master_secret(self._private_key, encrypted_master)
        except ValueError:
            log.info("HELLO from %s:%d not encrypted with our public key", *addr)
            return
        rs = secrets.token_bytes(NONCE_SIZE)
        keys = derive_keys(master, rc, rs, is_server=True)
        session = Session(addr, rc, keys, self._on_stream_data)
        try:
            replaced = self.sessions.add(session)
        except OverflowError:
            log.warning("session table full, HELLO from %s:%d dropped", *addr)
            return
        if replaced is not None:
            self._closed(replaced, "client restarted")
        tag = finished_tag(keys, rc, rs)
        session.hello_ack = pack_header(PacketType.HELLO_ACK, 0, session.connection_id, 0,
                                        len(rs + tag)) + rs + tag
        session.thread = threading.Thread(target=self._run_session, args=(session,), daemon=True)
        session.thread.start()
        log.info("session %08x from %s:%d", session.connection_id, *addr)
        self._sock.sendto(session.hello_ack, addr)

    # ---- one thread per session ----

    def _run_session(self, session):
        try:
            while not session.closed:
                try:
                    self._handle(session, session.inbox.get(timeout=TICK))
                    while not session.closed:    # all that is waiting, then one flush
                        self._handle(session, session.inbox.get_nowait())
                except queue.Empty:
                    pass
                if not session.closed:
                    self._flush(session)
                    self._check_timers(session)
        except Exception:
            # A bug while serving one client ends that client's session, not the server.
            log.exception("session %08x failed", session.connection_id)
            self.close_session(session, CloseReason.PROTOCOL_ERROR, "internal error")

    def _handle(self, session, item):
        if callable(item):
            item()                           # work posted by another thread
        else:
            self._on_packet(session, *item)

    def _on_packet(self, session, header, body):
        try:
            payload = unseal(session.keys, header, body)
        except CryptoError:
            return                           # forged, or a stray packet from an old session
        session.last_recv = time.monotonic()
        if header.type is PacketType.PING:
            self._send(session, PacketType.PONG)
        elif header.type is PacketType.CLOSE:
            if self.sessions.remove(session):
                self._closed(session, "client CLOSE")
        elif header.type in (PacketType.DATA, PacketType.ACK):
            session.reliable.on_packet(header.type, header.seq, header.flags, payload,
                                       time.monotonic())

    def _on_stream_data(self, session, stream_id, offset, data, fin):
        """A new DATA segment of this session (called on its own thread)."""
        if is_file_stream(stream_id):
            self.chat.relay_file(session, stream_id, offset, data, fin)
            return
        stream = session.streams.setdefault(stream_id, MessageStream())
        try:
            frames = stream.feed(offset, data)
        except PacketError:
            self.close_session(session, CloseReason.PROTOCOL_ERROR, "bad frame")
            return
        for frame in frames:
            self.chat.handle(session, frame)

    def _flush(self, session):
        try:
            packets = session.reliable.poll(time.monotonic())
        except ConnectionFailed:
            self.close_session(session, CloseReason.TIMEOUT, "retransmission limit")
            return
        for p in packets:
            self._send(session, p.type, p.payload, p.flags, p.seq)

    def _check_timers(self, session):
        now = time.monotonic()
        if now - session.last_recv > HEARTBEAT_TIMEOUT:
            self.close_session(session, CloseReason.TIMEOUT, "timeout")
        elif not session.authenticated and now - session.created > AUTH_DEADLINE:
            self.close_session(session, CloseReason.TIMEOUT, "no login")
        elif now - session.last_send > HEARTBEAT_INTERVAL:
            self._send(session, PacketType.PING)

    # ---- used by the chat service ----

    def send_message(self, session, msg_type, payload, msg_id=None):
        """Send one JSON message to a session. On the session's own thread it goes
        out at once; from any other thread it is posted to the session's thread."""
        msg_id = msg_id or f"srv-{next(self._msg_ids)}"
        stream = CHAT_STREAM if msg_type == "MSG_DELIVER" else CONTROL_STREAM
        frame = encode_message(msg_type, payload, msg_id)
        if threading.current_thread() is session.thread:
            session.reliable.send_stream(stream, frame)
            self._flush(session)
        else:
            session.post(lambda: session.reliable.send_stream(stream, frame))

    def close_session(self, session, reason, why):
        """Send CLOSE and forget the session (from any thread)."""
        if self.sessions.remove(session):
            self._send(session, PacketType.CLOSE, bytes([reason]))
            self._closed(session, why)

    def _closed(self, session, why):
        log.info("session %08x (%s) closed: %s", session.connection_id,
                 session.username or "-", why)
        if session.authenticated:
            self.chat.user_left(session.username)

    def _send(self, session, ptype, payload=b"", flags=0, seq=0):
        self._sock.sendto(seal(session.keys, ptype, flags, session.connection_id, seq, payload),
                          session.address)
        session.last_send = time.monotonic()

    def shutdown(self):
        self._stop.set()
        for session in self.sessions.all():
            self.close_session(session, CloseReason.SERVER_SHUTDOWN, "server shutdown")
        self._sock.close()


def main():
    parser = argparse.ArgumentParser(description="CollabNet CCP server (UDP)")
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=9000)
    parser.add_argument("--users-file", default="db/users.json")
    parser.add_argument("--private-key", default="db/server_private.pem",
                        help="stays on the server; created with --public-key if missing")
    parser.add_argument("--public-key", default="cert/server_public.pem",
                        help="what every client is given (--server-key)")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    if not os.path.exists(args.private_key):
        for path in (args.private_key, args.public_key):
            os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
        create_server_key(args.private_key, args.public_key)
        log.info("new RSA key pair; give %s to every client (--server-key)", args.public_key)
    server = CcpServer(args.host, args.port, UserStore(args.users_file),
                       load_private_key(args.private_key))
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        log.info("shutting down")
    finally:
        server.shutdown()
