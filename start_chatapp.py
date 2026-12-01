#!/usr/bin/env python3
"""
start_chatapp
~~~~~~~~~~~~~

Start one user's web agent: the browser UI over HTTP on the StreapRous raw-socket
TCP stack, and CCP over UDP to the server. Raw sockets need Linux and root, and
the framework's backend refuses loopback addresses, so use the machine's LAN IP.

    sudo .venv/bin/python start_chatapp.py --http-ip 192.168.56.103 --http-port 8080 \\
        --server 192.168.56.101:9000 --server-key cert/server_public.pem
    then open http://192.168.56.103:8080/
"""
import argparse

from apps import create_chatapp
from apps.agent import Agent
from start_backend import setup_rst_block
from streaprous_socket.udp_connection import discover_server

SERVER_PORT = 9000

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="CollabNet web agent")
    parser.add_argument("--http-ip", required=True, help="this machine's LAN IP, for the browser")
    parser.add_argument("--http-port", type=int, default=8080)
    parser.add_argument("--server", help="CCP server as ip:port; leave out to find it by broadcast")
    parser.add_argument("--server-key", required=True, help="the server's public key (PEM)")
    parser.add_argument("--download-dir", default="downloads")
    args = parser.parse_args()

    if args.server:
        host, _, port = args.server.rpartition(":")
        port = int(port)
    else:
        host, port = discover_server(SERVER_PORT), SERVER_PORT
    agent = Agent(host, port, args.server_key, args.download_dir)
    print(f"[ChatApp] CCP server {host}:{port}, UI at http://{args.http_ip}:{args.http_port}/")
    setup_rst_block(args.http_ip, args.http_port)   # the kernel must not reset our raw connections
    try:
        create_chatapp(args.http_ip, args.http_port, agent)
    finally:
        agent.disconnect()
