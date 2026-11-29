"""
daemon.chatservice
~~~~~~~~~~~~~~~~~~

What each JSON message does on the server (protocol-spec §8-§11): login and
presence, routing chat messages, negotiating and relaying files.

ChatService.handle() runs on the thread of the session that sent the message,
one message at a time in order. Replies go through server.send_message().
"""
import threading
import time

from streaprous_socket.reliable import WINDOW
from streaprous_socket.wire import FIRST_FILE_STREAM, CloseReason, decode_message

BROADCAST = "*"
MAX_TEXT = 4096
MAX_LOGIN_FAILURES = 5
# File segments waiting for a slow receiver before the sender is told rwnd = 0 (~256 KB).
RELAY_BACKLOG = 256


def _fields(body, **types):
    """The named fields of a request; ValueError if one has the wrong type."""
    values = [body[name] for name in types]
    if not all(isinstance(value, kind) for value, kind in zip(values, types.values())):
        raise ValueError("wrong field type")
    return values


class ChatService:
    def __init__(self, server, users):
        self.server = server
        self.users = users
        # Guards the transfer tables, and keeps USER_LIST / PRESENCE events in order.
        self._lock = threading.Lock()
        self._transfers = {}          # file_id -> {sender, target, filename, size_bytes, sha256, stream_id}
        self._by_stream = {}          # stream_id -> file_id
        self._next_stream = FIRST_FILE_STREAM
        self._handlers = {
            "AUTH": self._auth, "MSG": self._msg, "LOGOUT": self._logout, "FILE_OFFER": self._file_offer,
            "FILE_RESP": self._file_resp, "FILE_COMPLETE": self._file_complete,
        }

    def handle(self, session, frame):
        try:
            message = decode_message(frame)
            kind, body, msg_id = message["type"], message["payload"], message["id"]
            handler = self._handlers.get(kind)
        except (ValueError, KeyError, TypeError):
            return                                     # not a CCP message: dropped
        if handler is None:
            return self._error(session, "UNKNOWN_MESSAGE_TYPE", msg_id)
        if not session.authenticated and kind != "AUTH":
            return self._error(session, "NOT_AUTHENTICATED", msg_id)
        try:
            handler(session, body, msg_id)
        except (ValueError, KeyError, TypeError):
            self._error(session, "INVALID_PAYLOAD", msg_id)

    # ---- login, presence ----

    def _auth(self, session, body, msg_id):
        username, password = _fields(body, username=str, password=str)
        if session.authenticated:
            return self._error(session, "ALREADY_AUTHENTICATED", msg_id)
        if not self.users.verify(username, password):
            session.failed_logins += 1
            self._auth_ack(session, msg_id, "AUTH_FAILED")
            if session.failed_logins == MAX_LOGIN_FAILURES:
                self.server.close_session(session, CloseReason.PROTOCOL_ERROR, "failed logins")
            return
        with self._lock:      # the USER_LIST snapshot and the PRESENCE events stay in order
            error = self.server.sessions.login(session, username)
            self._auth_ack(session, msg_id, error)
            if error is None:
                self.server.send_message(session, "USER_LIST", {"users": self._online()})
                self._to_others(session, "PRESENCE", {"username": username, "status": "online"})

    def _auth_ack(self, session, msg_id, error):
        self.server.send_message(session, "AUTH_ACK", {
            "success": error is None, "username": session.username, "error": error}, msg_id)

    def _online(self):
        return [{"username": s.username, "ip": s.address[0], "port": s.address[1]}
                for s in self.server.sessions.online()]

    def _logout(self, session, body, msg_id):
        self.server.close_session(session, CloseReason.NORMAL, "logout")

    def user_left(self, username):
        """A logged-in session has ended: cancel its transfers, announce it offline."""
        with self._lock:
            gone = [t for t in self._transfers.values() if username in (t["sender"], t["target"])]
            for t in gone:
                self._forget(t["file_id"])
            for t in gone:
                other = t["target"] if t["sender"] == username else t["sender"]
                self._send_to(other, "FILE_CANCEL", {"file_id": t["file_id"], "reason": "peer offline"})
                if t["target"] == username:
                    self._reset_rwnd(t["sender"])
            for peer in self.server.sessions.online():
                self.server.send_message(peer, "PRESENCE", {"username": username, "status": "offline"})

    # ---- chat ----

    def _msg(self, session, body, msg_id):
        target, text = _fields(body, target=str, text=str)
        if not text.strip() or len(text) > MAX_TEXT:
            raise ValueError("empty or too long")
        deliver = {"sender": session.username, "target": target, "text": text,
                   "timestamp": time.time()}
        if target == BROADCAST:
            self._to_others(session, "MSG_DELIVER", deliver)
        elif not self._send_to(target, "MSG_DELIVER", deliver):
            self._error(session, self._absent(target), msg_id)

    # ---- files ----

    def _file_offer(self, session, body, msg_id):
        file_id, target, filename, size, sha256 = _fields(
            body, file_id=str, target=str, filename=str, size_bytes=int, sha256=str)
        peer = self.server.sessions.by_user(target)
        if peer is None:
            return self._error(session, self._absent(target), msg_id)
        offer = {"file_id": file_id, "filename": filename, "size_bytes": size, "sha256": sha256}
        with self._lock:
            if file_id in self._transfers:
                return self._error(session, "INVALID_PAYLOAD", msg_id)
            self._transfers[file_id] = {**offer, "sender": session.username, "target": target}
        self.server.send_message(peer, "FILE_OFFER_DELIVER", {**offer, "sender": session.username})

    def _file_resp(self, session, body, msg_id):
        file_id, accepted = _fields(body, file_id=str, accepted=bool)
        with self._lock:
            t = self._transfers.get(file_id)
            if t is None or t["target"] != session.username or "stream_id" in t:
                return self._error(session, "TRANSFER_NOT_FOUND", msg_id)
            if accepted:
                t["stream_id"] = self._next_stream
                self._by_stream[self._next_stream] = file_id
                self._next_stream += 1
            else:
                self._forget(file_id)
        reply = {"file_id": file_id, "accepted": accepted}
        if accepted:
            reply["stream_id"] = t["stream_id"]
            self.server.send_message(session, "FILE_READY", reply)
        self._send_to(t["sender"], "FILE_RESP_DELIVER", reply)

    def relay_file(self, session, stream_id, offset, data, fin):
        """A file segment from the sender: queue it on the receiver's connection."""
        with self._lock:
            t = self._transfers.get(self._by_stream.get(stream_id))
        if t is None:
            session.reliable.rwnd_limit = WINDOW
            return
        if t["sender"] != session.username:
            return
        peer = self.server.sessions.by_user(t["target"])
        if peer is None:
            session.reliable.rwnd_limit = WINDOW
            return
        peer.post(lambda: peer.reliable.enqueue_segment(stream_id, offset, data, fin))
        # Flow control across the relay: the sender's rwnd is the free room in the
        # relay buffer, 0 once RELAY_BACKLOG segments wait for the receiver. (Reading the
        # receiver's queue length from this thread is only a read; a slightly old
        # value shifts the limit by a segment.)
        if fin:
            session.reliable.rwnd_limit = WINDOW
        else:
            backlog = peer.inbox.qsize() + peer.reliable.queued_segments(stream_id)
            session.reliable.rwnd_limit = max(0, min(WINDOW, RELAY_BACKLOG - backlog))

    def _file_complete(self, session, body, msg_id):
        """The receiver checked the SHA-256; forward its verdict to the sender."""
        file_id, success = _fields(body, file_id=str, success=bool)
        with self._lock:
            t = self._transfers.get(file_id)
            if t is None or t["target"] != session.username:
                return self._error(session, "TRANSFER_NOT_FOUND", msg_id)
            self._forget(file_id)
        self._reset_rwnd(t["sender"])
        self._send_to(t["sender"], "FILE_COMPLETE", {
            "file_id": file_id, "success": success, "error": body.get("error")})

    def _reset_rwnd(self, username):
        """Restore the sender's relay rwnd limit once a transfer ends or is cancelled."""
        sender = self.server.sessions.by_user(username)
        if sender is not None:
            sender.post(lambda: setattr(sender.reliable, "rwnd_limit", WINDOW))

    def _forget(self, file_id):
        t = self._transfers.pop(file_id)
        self._by_stream.pop(t.get("stream_id"), None)

    # ---- helpers ----

    def _send_to(self, username, msg_type, payload):
        peer = self.server.sessions.by_user(username)
        if peer is not None:
            self.server.send_message(peer, msg_type, payload)
        return peer is not None

    def _to_others(self, session, msg_type, payload):
        for peer in self.server.sessions.online():
            if peer is not session:
                self.server.send_message(peer, msg_type, payload)

    def _absent(self, username):
        return "USER_OFFLINE" if self.users.exists(username) else "USER_NOT_FOUND"

    def _error(self, session, code, msg_id):
        """`msg_id` is the id of the request that failed, so the client can match them."""
        self.server.send_message(session, "ERROR", {"code": code}, msg_id)