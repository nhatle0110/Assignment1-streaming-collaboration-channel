# CollabNet

A LAN collaboration app for the Network Application project (A1), built on the
CO3094 **StreapRous** framework: login and presence, global and private chat,
and file transfer between users through a central server.

All traffic between machines is **UDP**, carrying our own protocol **CCP**
(CollabNet Channel Protocol, see [protocol-spec.md](protocol-spec.md)):

- **reliability**: Selective Repeat, one timer per packet, only missing packets are resent;
- **flow control**: the receiver's window `rwnd` travels in every ACK;
- **congestion control**: slow start, then TCP CUBIC;
- **no head-of-line blocking**: chat, control messages and every file use separate streams;
- **security**: RSA key exchange, AES-256-CBC + HMAC-SHA256 on every packet (like the course's "t-tls").

The browser talks HTTP to its user's agent over the framework's **raw-socket TCP**
(`create_backend`). The operating system's TCP is not used anywhere.

## 1. Install

Python 3.10 or newer.

```bash
cd CollabNet
python3 -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\activate
pip install -r requirements.txt    # cryptography, netifaces
```

## 2. Start the server (terminal 1, any OS)

```bash
python start_server.py --port 9000
```

- On the first start the server creates its RSA key pair: `db/server_private.pem`
  stays on the server, `cert/server_public.pem` is copied to every client machine.
- Accounts are read from `db/users.json` (salted password hashes). It already holds
  `alice, bob, carol, dave, quoc, khang, nhat, tri, an`, all with the password `demopass`.
  To add an account, with the server stopped:

  ```bash
  python -c "from daemon.users import UserStore as U; s = U('db/users.json'); s.add('minh', 'secret'); s.save()"
  ```

## 3. Connect clients

### Terminal client (terminal 2, 3, ..., any OS)

```bash
python start_cli.py --host 192.168.56.101 --server-key cert/server_public.pem --username alice
python start_cli.py --server-key cert/server_public.pem --username bob    # finds the server by UDP broadcast
```

| Command | Does |
|---|---|
| `/broadcast <text>` | message everyone |
| `/private <user> <text>` | private message |
| `/users` | online users |
| `/send <user> <path>` | offer a file |
| `/accept <id>`, `/reject <id>` | answer an incoming file (the first characters of the id are enough) |
| `/files` | transfers and their progress |
| `/net` | RTT, timeout, share of resent packets, congestion window |
| `/quit` | log out |

Received files go to `downloads/` (option `--download-dir`).

### Browser (Linux, root)

The web agent serves the page with the StreapRous raw-socket backend. Raw TCP
sockets need **Linux and root**: macOS does not deliver TCP segments to raw
sockets and Windows does not allow sending them. The framework's backend also
refuses loopback, so use the machine's LAN address. On macOS or Windows, run
the agent in a Linux VM (VirtualBox, UTM) or WSL 2; the browser can stay on the host.

```bash
sudo .venv/bin/python start_chatapp.py --http-ip 192.168.56.103 --http-port 8080 \
     --server 192.168.56.101:9000 --server-key cert/server_public.pem
# then open http://192.168.56.103:8080/      (user alice, password demopass)
```

Start one agent per browser user, each on its own `--http-port`. Before serving,
the agent calls the framework's `setup_rst_block()` (iptables), so the kernel
does not reset connections it does not know about.

## 4. Tests: local network simulation

```bash
python -m unittest discover -s tests -v       # about 2 minutes
```

- `test_reliable.py`: Selective Repeat, fast retransmit, timeouts and CUBIC, in memory.
- `test_system.py`: real processes, as if started from several terminals: the server,
  a network simulator (`tests/netsim.py`, which drops, delays, reorders, duplicates
  and rate-limits datagrams) and terminal clients and browser users. It covers login and
  presence, a client killed with `kill -9`, a server crash, discovery, broadcast and private chat,
  30 messages in order at 30 % loss, encryption on the wire, forged and replayed packets,
  file transfers checked with SHA-256, a 5-second network outage, and 20 clients at once.
  Browser users go through the framework's raw-socket HTTP path: `tests/rawhttp.py` puts
  the browser's TCP segments into the framework's queue and replaces only the raw socket,
  so no root is needed.

`KEEP_LOGS=1` keeps every process's log.

## 5. Layout

The folders are the framework's own; new files sit where the framework puts things of that kind.

```text
start_server.py         central CCP server            (new)
start_chatapp.py        web agent: UI + CCP client     (new, replaces start_sampleapp.py)
start_cli.py            terminal client                (new)
start_backend.py        framework (setup_rst_block is used by start_chatapp.py)

streaprous_socket/      transport
  streaprous_raw_connection.py, streaprous_packet_dispatcher.py   framework: TCP on a raw socket, for HTTP
  wire.py                      CCP packet format, JSON frames, per-stream reassembly   (new)
  reliable.py                  Selective Repeat, rwnd, CUBIC                           (new)
  crypto.py                    RSA handshake, key derivation, AES-CBC + HMAC           (new)
  udp_connection.py            client end of a CCP connection, discovery               (new)
daemon/                 server processes
  backend.py, httpadapter.py, request.py, response.py, streaprous.py, dictionary.py   framework
  ccpserver.py          UDP dispatcher + one thread per client                          (new)
  chatservice.py        login, presence, chat routing, file relay                       (new)
  sessions.py, users.py connection table, accounts                                      (new)
apps/                   web apps (framework's place for sampleapp.py)
  chatapp.py            StreapRous routes /api/* (replaces sampleapp.py)                (new)
  agent.py, cli.py, filetransfer.py   the client application                           (new)
www/index.html, static/js/, static/css/   the browser UI (served by the framework)
db/                     server only: users.json (accounts), server_private.pem (created at first start)
cert/                   server_public.pem, given to the clients (created at first start)
tests/                  unit tests and system tests (network simulator)
```

## 6. Changes to the framework

`CollabNet/` started as an exact copy of `CO3094_streaprous/`. Rules we kept:
original files are changed only at their TODOs (marked `TODO (DONE)`); a change
outside a TODO is made only when needed and marked `FIX (ngoài TODO)` with the
reason; code that A1 never runs is deleted (listed below, not marked in the code);
line endings are unchanged, so `diff --strip-trailing-cr` against the original
shows exactly these edits.

**Removed** (not used, or using the OS's TCP): `daemon/proxy.py`, `start_proxy.py`,
`config/proxy.conf`, `daemon/utils.py` (Python 2 code, never imported), the root
`__init__.py` (imported a non-existent `app` package), `apps/sampleapp.py`,
`start_sampleapp.py`, the sample pages `www/form.html`, `www/login.html`,
`static/css/styles.css`, `static/images/`. `www/index.html` now holds our UI.

**TODOs done**
- `daemon/request.py`: parse headers and body; route hook on `(method, path)`; cookies.
- `daemon/response.py`: other MIME types (JavaScript, CSV, XML, images, video, audio) served
  from `static/`; `build_content` refuses paths that leave the web folders (`/../..`).
- `daemon/httpadapter.py`, raw path (`handle_client_raw`): call the route handler with
  `(headers, body)` and reply with its JSON; send with `run_conn_send`; close with
  `close_connection` (the draft's fixed 5-second wait is gone).
- `streaprous_socket/streaprous_raw_connection.py`: no IP fragmentation (Don't Fragment,
  a new identification per datagram, segments of at most 1200 bytes); TCP flags as a
  parameter (PSH only on the last segment); a larger receive buffer for the raw socket.

**Dead code deleted** (never called by A1; every TODO left undone was in it, so none remain)

| File | Deleted | Why |
|---|---|---|
| `daemon/backend.py` | `handle_client`, `handle_client_callback`, `handle_client_coroutine`, `async_server`, `run_backend_standard`; `mode_async`, the selector, the `coroutine` branch of `run_backend`; a `return` after `raise` | the OS's TCP (plain and asyncio sockets); `mode_async` was always `"threading"` |
| `daemon/httpadapter.py` | `handle_client`, `handle_client_coroutine`, `extract_cookies`, `build_response`, `build_json_response`, `add_headers`, `build_proxy_headers`, the commented-out `get_connection` | the OS's TCP and the proxy; `extract_cookies` and `build_response` used undefined names |
| `daemon/request.py` | `prepare_body`, `prepare_content_length`, `prepare_auth`, `prepare_cookies` | build an outgoing request; `prepare_body` used an undefined name |
| `streaprous_raw_connection.py` | `register_keep_port_alive`, `clean_expired_connections`, `close_all_connections`, `DEFAULT_LISTEN_IP/PORT`, `DEFAULT_INTERFACE_NAME` | never called |
| `streaprous_packet_dispatcher.py` | `stop_packet_dispatcher` | never called |
| `start_backend.py` | `parse_arguments` | never called (`__main__` parses its own arguments) |

Also deleted: unused imports (`argparse`, `asyncio`, `inspect`, `time`, `socket`,
`CaseInsensitiveDict`, `from .response import *`, …), a second import of
`create_backend` in `daemon/__init__.py`, the unused `envelop_content` of
`Response.build_response`, a needless `global` and `f` prefixes without placeholders.

**Fixes outside TODOs**
- F1 `request.py` `extract_request_line`: returned 2 values instead of 3 on a bad request line.
- F3 `streaprous_raw_connection.py` `run_conn_recv`: a duplicate or out-of-order segment was
  returned as the next bytes (corrupting uploads); now dropped and the expected byte re-ACKed
  (Go-Back-N receiver).
- F4 `run_conn_send`: sent the whole reply as one segment and never resent it; now Go-Back-N
  (segments of 1200 bytes, window 8, resend after 0.5 s without a new ACK).
- F5 `daemon/__init__.py`, `apps/__init__.py`: imports of the removed `proxy` / `sampleapp`.
- F6 `httpadapter.py` `read_request`: read headers, then `Content-Length` bytes, because a
  request with a body arrives in many segments.
- F7 `request.py`: log only the request line, not the body (passwords, file bytes).

## License

The framework: see [LICENSE](LICENSE), educational use only for CO3093/CO3094.
