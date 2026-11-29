"""
apps.cli
~~~~~~~~

The terminal client: the same Agent as the browser UI, with text instead of HTTP.

    python start_cli.py --host 192.168.56.101 --server-key cert/server_public.pem --username alice
"""
import argparse
import getpass
import sys
import threading

from streaprous_socket.udp_connection import discover_server

from .agent import Agent

HELP = """Commands:
  /broadcast <text>         message everyone
  /private <user> <text>    private message
  /users                    online users
  /send <user> <path>       offer a file
  /accept <id>              accept an incoming file (the first characters of the id are enough)
  /reject <id>              reject an incoming file
  /files                    list transfers
  /net                      RTT, resent share, congestion window
  /quit                     log out"""


class CliClient:
    """Turns agent events into lines of text and lines of text into agent calls."""

    def __init__(self, agent):
        self.agent = agent
        self.me = None
        self.auth_error = None
        self.users = set()
        self.transfers = {}               # file_id -> latest "file" event
        self.net = {}
        self.auth_done = threading.Event()
        self.disconnected = threading.Event()
        self._next = 0

    def pump_events(self, timeout=0.5):
        events, self._next = self.agent.poll_events(self._next, timeout)
        return [line for line in map(self.handle_event, events) if line]

    def handle_event(self, ev):
        kind = ev["type"]
        if kind == "auth_ack":
            self.me, self.auth_error = ev["username"], ev["error"]
            self.auth_done.set()
        elif kind == "conn" and ev["state"] == "disconnected":
            self.disconnected.set()
            self.auth_error = self.auth_error or ev["reason"]
            self.auth_done.set()
            return "[connection] disconnected" if self.me else None
        elif kind == "user_list":
            self.users = {u["username"] for u in ev["users"]}
            return "[online] " + ", ".join(sorted(self.users))
        elif kind == "presence":
            (self.users.add if ev["status"] == "online" else self.users.discard)(ev["username"])
            return f"[presence] {ev['username']} {ev['status']}"
        elif kind == "msg":
            where = "all" if ev["target"] == "*" else "private"
            return f"[{where}] {ev['sender']}: {ev['text']}"
        elif kind == "file_incoming":
            return (f"[file] {ev['sender']} offers {ev['filename']} ({ev['size_bytes']} B)"
                    f" - /accept {ev['file_id'][:8]}")
        elif kind == "file":
            return self._file_line(ev)
        elif kind == "error":
            return f"[error] {ev['code']}"
        elif kind == "net":
            self.net = ev
        return None

    def _file_line(self, ev):
        old = self.transfers.get(ev["file_id"])
        self.transfers[ev["file_id"]] = ev
        if ev["state"] == "incoming" or (old and old["state"] == ev["state"]):
            return None                       # announced already / only progress (see /files)
        arrow = "->" if ev["direction"] == "send" else "<-"
        line = f"[file] {ev['filename']} {arrow} {ev['peer']}: {ev['state']}"
        if ev.get("path"):
            line += f" (saved to {ev['path']})"
        if ev.get("error"):
            line += f" ({ev['error']})"
        return line

    def run_command(self, line):
        """Run one input line; return text to print. EOFError on /quit."""
        command, _, rest = line.strip().partition(" ")
        target, _, text = rest.strip().partition(" ")
        if command == "/quit":
            raise EOFError
        if command == "/users":
            return "[online] " + ", ".join(sorted(self.users))
        if command == "/files":
            return "\n".join(f"  {fid[:8]} {ev['filename']} {ev['direction']} {ev['peer']} "
                             f"{ev['state']} {ev['transferred_bytes']}/{ev['size_bytes']} B"
                             for fid, ev in self.transfers.items()) or "no transfers"
        if command == "/net":
            n = self.net
            return (f"[net] rtt {n.get('rtt_ms') or 0:.0f} ms, timeout {n.get('timeout_ms', 0):.0f} ms, "
                    f"resent {100 * n.get('resent', 0):.1f}%, cwnd {n.get('cwnd')}")
        if command == "/broadcast" and rest.strip():
            return self._result(self.agent.send_text("*", rest.strip()))
        if command == "/private" and text.strip():
            return self._result(self.agent.send_text(target, text.strip()))
        if command == "/send" and text.strip():
            try:
                with open(text.strip(), "rb") as f:
                    data = f.read()
            except OSError as exc:
                return f"cannot read {text.strip()}: {exc.strerror}"
            return self._result(self.agent.offer_file(target, text.strip(), data))
        if command in ("/accept", "/reject") and target:
            matches = [fid for fid, ev in self.transfers.items()
                       if fid.startswith(target) and ev["state"] == "incoming"]
            if len(matches) != 1:
                return f"no incoming file matches {target!r}"
            return self._result(self.agent.respond_file(matches[0], command == "/accept"))
        return HELP

    @staticmethod
    def _result(result):
        return None if result["ok"] else f"[error] {result['code']}"


def main():
    parser = argparse.ArgumentParser(description="CollabNet terminal client")
    parser.add_argument("--host", help="server IP; leave out to find the server by broadcast")
    parser.add_argument("--port", type=int, default=9000)
    parser.add_argument("--server-key", required=True, help="the server's public key (PEM)")
    parser.add_argument("--username")
    parser.add_argument("--download-dir", default="downloads")
    args = parser.parse_args()

    host = args.host or discover_server(args.port)
    username = args.username or input("Username: ").strip()
    password = (getpass.getpass("Password: ") if sys.stdin.isatty()
                else sys.stdin.readline().rstrip("\r\n"))
    agent = Agent(host, args.port, args.server_key, args.download_dir)
    cli = CliClient(agent)
    if not agent.login(username, password)["ok"]:
        print("Could not log in: server unreachable", file=sys.stderr)
        return 1
    early = []                                # e.g. the USER_LIST right after AUTH_ACK
    while not cli.auth_done.is_set():
        early += cli.pump_events()
    if cli.me is None:
        print(f"Could not log in: {cli.auth_error}", file=sys.stderr)
        agent.disconnect()
        return 1

    print(f"Logged in as {cli.me}.\n{HELP}")
    print("\n".join(early + cli.pump_events(0)))
    stop = threading.Event()

    def print_events():
        while not stop.is_set():
            for line in cli.pump_events():
                print(f"\r{line}\n> ", end="", flush=True)

    printer = threading.Thread(target=print_events, daemon=True)
    printer.start()
    try:
        while not cli.disconnected.is_set():
            line = input("> ")
            reply = cli.run_command(line) if line.strip() else None
            if reply:
                print(reply)
    except (KeyboardInterrupt, EOFError):
        pass
    finally:
        stop.set()
        printer.join()
        agent.logout()
        print("Disconnected")
    return 0
