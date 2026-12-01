"""
daemon.sessions
~~~~~~~~~~~~~~~

The server's connection table, the CCP counterpart of `connections` in
streaprous_raw_connection: one Session per client, found by connection_id and
valid only for the (ip, port) that did the handshake.

Each Session belongs to one thread (see daemon.ccpserver). Only that thread
touches session.reliable and session.streams; other threads hand it work
through session.inbox.
"""
import queue
import secrets
import threading
import time

from streaprous_socket.reliable import ReliableConnection

MAX_SESSIONS = 256


class Session:
    def __init__(self, address, rc, keys, on_stream_data):
        self.address = address
        self.rc = rc                        # client nonce: recognises a repeated HELLO
        self.keys = keys
        self.hello_ack = None               # resent if the client repeats its HELLO
        self.connection_id = 0
        self.username = None
        self.authenticated = False
        self.closed = False
        self.failed_logins = 0
        self.streams = {}                   # stream id -> MessageStream
        self.reliable = ReliableConnection(
            lambda *segment: on_stream_data(self, *segment),
            lambda: sum(s.buffered for s in self.streams.values()))
        self.inbox = queue.Queue()          # (header, body) from the dispatcher, or a function
        self.thread = None                  # the thread that serves this session
        self.created = self.last_recv = self.last_send = time.monotonic()

    def post(self, work):
        """Run work() on this session's own thread."""
        self.inbox.put(work)


class SessionTable:
    def __init__(self):
        self._lock = threading.Lock()
        self._by_id = {}
        self._by_address = {}
        self._by_user = {}

    def add(self, session):
        """Give the session a connection_id and store it. Returns the session it
        replaces (the same address with a new HELLO: the client restarted), or None.
        Raises OverflowError when the table is full."""
        with self._lock:
            old = self._by_address.get(session.address)
            if old is not None:
                self._remove_locked(old)
            elif len(self._by_id) >= MAX_SESSIONS:
                raise OverflowError("session table full")
            while session.connection_id == 0 or session.connection_id in self._by_id:
                session.connection_id = secrets.randbits(32)
            self._by_id[session.connection_id] = session
            self._by_address[session.address] = session
            return old

    def by_address(self, address):
        with self._lock:
            return self._by_address.get(address)

    def lookup(self, connection_id, address):
        with self._lock:
            session = self._by_id.get(connection_id)
        return session if session is not None and session.address == address else None

    def by_user(self, username):
        with self._lock:
            return self._by_user.get(username)

    def all(self):
        with self._lock:
            return list(self._by_id.values())

    def online(self):
        with self._lock:
            return list(self._by_user.values())

    def login(self, session, username):
        """Claim a username. Returns an error code, or None on success."""
        with self._lock:
            if username in self._by_user:
                return "ALREADY_LOGGED_IN"
            self._by_user[username] = session
            session.username, session.authenticated = username, True
            return None

    def remove(self, session):
        """True if this call removed it (so 'offline' is announced only once)."""
        with self._lock:
            return self._remove_locked(session)

    def _remove_locked(self, session):
        if self._by_id.get(session.connection_id) is not session:
            return False
        del self._by_id[session.connection_id]
        del self._by_address[session.address]
        if session.authenticated:
            del self._by_user[session.username]
        session.closed = True
        return True
