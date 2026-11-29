"""
apps.agent
~~~~~~~~~~

The client application, shared by the browser UI (apps.chatapp) and the terminal (apps.cli).

    UI command   -> Agent method       -> Connection.send()   -> server
    server reply -> Agent._on_message  -> event list           -> /api/events or the CLI

Events are dicts with a "type": conn, auth_ack, user_list, presence, msg, error,
file_incoming, file and net (described in static/js/api.js).
"""
import os
import threading
import time
import uuid

from streaprous_socket.crypto import load_public_key
from streaprous_socket.udp_connection import Connection

from .filetransfer import FileReceiver, file_info, iter_segments

TICK = 0.2              # progress bars and the network panel are updated this often
AUTH_TIMEOUT = 10.0
LONG_POLL = 25.0        # /api/events waits this long for a new event
KEEP_EVENTS = 10_000    # older events are forgotten (their indices keep counting)


def _error(code):
    return {"ok": False, "code": code}


class Agent:
    def __init__(self, server_host, server_port, server_key_path, download_dir="downloads"):
        self.server = (server_host, server_port)
        self.server_key = load_public_key(server_key_path)
        self.download_dir = download_dir
        os.makedirs(os.path.join(download_dir, "outgoing"), exist_ok=True)
        self._events = []
        self._first_event = 0          # index of self._events[0]
        self._cond = threading.Condition()
        self._conn = None
        self.username = None
        self._auth_deadline = None
        self._sends = {}               # file_id -> transfer info, files we send
        self._recvs = {}               # file_id -> transfer info, files we receive
        self._offer_ids = {}           # id of a FILE_OFFER message -> file_id
        self._receivers = {}           # stream_id -> FileReceiver
        self._early = {}               # stream_id -> segments that came before FILE_READY
        threading.Thread(target=self._ticker, daemon=True).start()

    # ---- events (long-polled by the browser, read by the CLI) ----

    def push(self, event_type, **fields):
        with self._cond:
            self._events.append({"type": event_type, **fields})
            if len(self._events) > KEEP_EVENTS:
                del self._events[0]
                self._first_event += 1
            self._cond.notify_all()

    def poll_events(self, since, timeout=LONG_POLL):
        """Events from index `since` on; waits up to `timeout` for the first one."""
        with self._cond:
            self._cond.wait_for(lambda: since < self._first_event + len(self._events), timeout)
            start = max(0, since - self._first_event)
            return self._events[start:], self._first_event + len(self._events)

    # ---- commands from the UI ----

    def login(self, username, password):
        """Connect (HELLO) and send AUTH; the result comes later as an auth_ack event."""
        self.disconnect()
        self.push("conn", state="connecting")
        try:
            conn = Connection(*self.server, self.server_key,
                              on_message=lambda m: self._on_message(m, conn),
                              on_file_data=self._on_file_data)
            conn.connect()
        except OSError:            # unknown host, unreachable network, no HELLO_ACK
            self.push("conn", state="disconnected", reason="server unreachable")
            return _error("SERVER_UNREACHABLE")
        self._conn = conn
        self.push("conn", state="established")
        self._auth_deadline = time.monotonic() + AUTH_TIMEOUT
        conn.send("AUTH", {"username": username, "password": password})
        return {"ok": True}

    def send_text(self, target, text):
        if not text.strip():
            return _error("INVALID_PAYLOAD")
        return self._call(Connection.send_chat, "MSG", {"target": target, "text": text})

    def logout(self):
        conn = self._conn
        if conn is not None and self.username:
            self.push("conn", state="closing")
            conn.send("LOGOUT", {})
            deadline = time.monotonic() + 1.0       # the server answers with CLOSE
            while conn.connected and time.monotonic() < deadline:
                time.sleep(0.02)
        self.disconnect()
        return {"ok": True}

    def disconnect(self):
        conn, self._conn = self._conn, None
        if conn is not None:
            conn.close()
            self._link_down("logged out")

    def offer_file(self, target, filename, data):
        """Keep the uploaded bytes in downloads/outgoing, then send FILE_OFFER."""
        if self._conn is None or not self.username:
            return _error("NOT_AUTHENTICATED")
        file_id = uuid.uuid4().hex
        name = os.path.basename(filename) or "upload.bin"
        path = os.path.join(self.download_dir, "outgoing", f"{file_id}_{name}")
        with open(path, "wb") as f:
            f.write(data)
        size, sha256 = file_info(path)
        info = {"peer": target, "filename": name, "size_bytes": size, "sha256": sha256,
                "path": path, "state": "offered", "done": 0}
        self._sends[file_id] = info
        self._file_event(file_id, "send", info)
        msg_id = uuid.uuid4().hex
        self._offer_ids[msg_id] = file_id       # before sending: an ERROR reply can be quick
        result = self._call(Connection.send, "FILE_OFFER", {
            "file_id": file_id, "target": target, "filename": name,
            "size_bytes": size, "sha256": sha256}, 0, msg_id)
        if not result["ok"]:
            self._finish(file_id, "send", "failed", error=result["code"])
            return result
        return {"ok": True, "file_id": file_id}

    def respond_file(self, file_id, accepted):
        info = self._recvs.get(file_id)
        if info is None or info["state"] != "incoming":
            return _error("TRANSFER_NOT_FOUND")
        result = self._call(Connection.send, "FILE_RESP", {"file_id": file_id, "accepted": accepted})
        if result["ok"] and accepted:
            self._set_state(file_id, "recv", info, "ready")
        elif result["ok"]:
            self._finish(file_id, "recv", "rejected")
        return result

    def _call(self, send, *args):
        conn = self._conn
        if conn is None or not self.username:
            return _error("NOT_AUTHENTICATED")
        try:
            send(conn, *args)
        except ConnectionError:
            return _error("NOT_CONNECTED")
        return {"ok": True}

    # ---- from the connection's receive thread ----

    def _on_message(self, msg, conn):
        if conn is not self._conn:
            return                              # left over from an earlier login
        kind, body = msg["type"], msg["payload"]
        if kind == "AUTH_ACK":
            self._auth_deadline = None
            self.push("auth_ack", success=body["success"], username=body["username"], error=body["error"])
            if body["success"]:
                self.username = body["username"]
                self.push("conn", state="authenticated")
            else:
                self.disconnect()
        elif kind == "USER_LIST":
            self.push("user_list", users=body["users"])
        elif kind == "PRESENCE":
            self.push("presence", username=body["username"], status=body["status"])
        elif kind == "MSG_DELIVER":
            self.push("msg", sender=body["sender"], target=body["target"], text=body["text"],
                      timestamp=body["timestamp"])
        elif kind == "ERROR":
            file_id = self._offer_ids.pop(msg["id"], None)
            if file_id is not None:              # e.g. FILE_OFFER to an offline user
                self._finish(file_id, "send", "failed", error=body["code"])
            self.push("error", code=body["code"])
        elif kind == "FILE_OFFER_DELIVER":
            self._recvs[body["file_id"]] = {"peer": body["sender"], "filename": body["filename"],
                                         "size_bytes": body["size_bytes"], "sha256": body["sha256"],
                                         "state": "incoming", "done": 0}
            self.push("file_incoming", file_id=body["file_id"], sender=body["sender"],
                      filename=body["filename"], size_bytes=body["size_bytes"], sha256=body["sha256"])
            self._file_event(body["file_id"], "recv", self._recvs[body["file_id"]])
        elif kind == "FILE_RESP_DELIVER":
            self._on_file_resp(body, conn)
        elif kind == "FILE_READY":
            self._on_file_ready(body)
        elif kind == "FILE_COMPLETE":            # the receiver's SHA-256 verdict on our file
            if body["success"]:
                self._finish(body["file_id"], "send", "completed")
            else:
                self._finish(body["file_id"], "send", "failed", error=body["error"])
        elif kind == "FILE_CANCEL":
            self._cancel(body["file_id"], body["reason"], conn)
        elif kind == "DISCONNECTED":
            self._conn = None
            self._link_down(body["reason"])

    def _on_file_resp(self, body, conn):
        file_id = body["file_id"]
        info = self._sends[file_id]
        self._offer_ids = {k: v for k, v in self._offer_ids.items() if v != file_id}
        if not body["accepted"]:
            return self._finish(file_id, "send", "rejected")
        info["stream_id"] = body["stream_id"]
        conn.send_file(body["stream_id"], iter_segments(info["path"], info["size_bytes"]))
        self._set_state(file_id, "send", info, "transferring")

    def _on_file_ready(self, body):
        info = self._recvs[body["file_id"]]
        info["stream_id"] = body["stream_id"]
        info["receiver"] = FileReceiver(body["file_id"], info["filename"], info["size_bytes"],
                                        info["sha256"], self.download_dir)
        self._receivers[body["stream_id"]] = info["receiver"]
        self._set_state(body["file_id"], "recv", info, "transferring")
        for segment in self._early.pop(body["stream_id"], []):
            self._on_file_data(body["stream_id"], *segment)

    def _on_file_data(self, stream_id, offset, data, fin):
        receiver = self._receivers.get(stream_id)
        if receiver is None:                     # DATA overtook FILE_READY (another stream)
            self._early.setdefault(stream_id, []).append((offset, data, fin))
            return
        if not receiver.on_data(offset, data, fin):
            return
        del self._receivers[stream_id]
        error = receiver.finish()
        self._call(Connection.send, "FILE_COMPLETE", {
            "file_id": receiver.file_id, "success": error is None, "error": error})
        if error:
            self._finish(receiver.file_id, "recv", "failed", error=error)
        else:
            self._finish(receiver.file_id, "recv", "completed", path=receiver.final_path)

    def _cancel(self, file_id, reason, conn):
        for direction, table in (("send", self._sends), ("recv", self._recvs)):
            info = table.get(file_id)
            if info is None:
                continue
            if direction == "send" and "stream_id" in info:
                conn.cancel_stream(info["stream_id"])
            if "receiver" in info:
                self._receivers.pop(info["stream_id"], None)
                info["receiver"].abort()
            self._finish(file_id, direction, "failed", error=reason)

    def _link_down(self, reason):
        """The connection is gone: every transfer failed, partial files are deleted."""
        for receiver in self._receivers.values():
            receiver.abort()
        self._receivers.clear()
        self._early.clear()
        for file_id in list(self._sends):
            self._finish(file_id, "send", "failed", error=reason)
        for file_id in list(self._recvs):
            self._finish(file_id, "recv", "failed", error=reason)
        self.username = None
        self.push("conn", state="disconnected", reason=reason)

    # ---- file events ----

    def _file_event(self, file_id, direction, info, **extra):
        done = info["size_bytes"] if info["state"] == "completed" else info["done"]
        self.push("file", file_id=file_id, direction=direction, peer=info["peer"],
                  filename=info["filename"], size_bytes=info["size_bytes"],
                  state=info["state"], transferred_bytes=done, **extra)

    def _set_state(self, file_id, direction, info, state):
        info["state"] = state
        self._file_event(file_id, direction, info)

    def _finish(self, file_id, direction, state, **extra):
        """A final state: report it once and forget the transfer."""
        info = (self._sends if direction == "send" else self._recvs).pop(file_id, None)
        if info is not None:
            info["state"] = state
            self._file_event(file_id, direction, info, **extra)

    def _ticker(self):
        """Progress bars, the network panel and the login timeout."""
        last_net = 0.0
        while True:
            time.sleep(TICK)
            conn = self._conn
            if conn is None:
                continue
            if self._auth_deadline and time.monotonic() > self._auth_deadline:
                self._auth_deadline = None
                self.push("auth_ack", success=False, username=None, error="TIMEOUT")
                self.disconnect()
                continue
            for file_id, info in list(self._sends.items()):
                if info["state"] == "transferring":
                    done, sending = conn.send_progress(info["stream_id"])
                    if done != info["done"] or not sending:
                        info["done"] = done
                        # all bytes ACKed by the server: wait for the receiver's verdict
                        self._set_state(file_id, "send", info, "transferring" if sending else "verifying")
            for file_id, info in list(self._recvs.items()):
                if info["state"] == "transferring" and info["receiver"].received != info["done"]:
                    info["done"] = info["receiver"].received
                    self._file_event(file_id, "recv", info)
            if self.username and time.monotonic() - last_net >= 1.0:
                last_net = time.monotonic()
                self.push("net", **conn.stats())
