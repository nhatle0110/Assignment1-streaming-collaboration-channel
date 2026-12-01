"""
daemon.users
~~~~~~~~~~~~

User accounts in db/users.json, as salted password hashes (PBKDF2-HMAC-SHA256 from
Python's hashlib); the password itself is never stored or logged.

    {"alice": {"salt": "<hex>", "hash": "<hex>"}, ...}

The server only reads the file. add() and save() create accounts offline (see README).
"""
import hashlib
import hmac
import json
import os
import re
import secrets

ITERATIONS = 100_000
USERNAME = re.compile(r"[a-z0-9_]{2,32}")     # "*" (broadcast) can never be a username


def _hash(password, salt):
    return hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt, ITERATIONS)


class UserStore:
    def __init__(self, path):
        self.path = path
        self._users = {}
        if os.path.exists(path):
            with open(path, encoding="utf-8") as f:
                self._users = json.load(f)

    def exists(self, username):
        return username in self._users

    def verify(self, username, password):
        record = self._users.get(username)
        return record is not None and hmac.compare_digest(
            _hash(password, bytes.fromhex(record["salt"])), bytes.fromhex(record["hash"]))

    def add(self, username, password):
        """Create an account; False if the name is taken."""
        if not USERNAME.fullmatch(username):
            raise ValueError(f"invalid username {username!r}")
        if username in self._users:
            return False
        salt = secrets.token_bytes(16)
        self._users[username] = {"salt": salt.hex(), "hash": _hash(password, salt).hex()}
        return True

    def save(self):
        with open(self.path, "w", encoding="utf-8") as f:
            json.dump(self._users, f, indent=2)
