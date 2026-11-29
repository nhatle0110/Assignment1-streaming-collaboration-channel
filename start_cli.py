#!/usr/bin/env python3
"""
start_cli
~~~~~~~~~

Start the terminal client (any OS: it only needs UDP).

    python start_cli.py --host 192.168.56.101 --server-key cert/server_public.pem --username alice
    python start_cli.py --server-key cert/server_public.pem      # find the server by broadcast
"""
from apps.cli import main

if __name__ == "__main__":
    raise SystemExit(main())
