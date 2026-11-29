#!/usr/bin/env python3
"""
start_server
~~~~~~~~~~~~

Start the central CollabNet server: CCP over one UDP socket.

    python start_server.py --port 9000

Accounts are read from db/users.json. The first start creates the server's RSA
key pair: db/server_private.pem stays on the server, cert/server_public.pem is
given to every client (option --server-key).
"""
from daemon.ccpserver import main

if __name__ == "__main__":
    main()
