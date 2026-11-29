#
# Copyright (C) 2026 pdnguyen of HCMC University of Technology VNU-HCM.
# All rights reserved.
# This file is part of the CO3093/CO3094 course.
#
# StreapRous release
#
# The authors hereby grant to Licensee personal permission to use
# and modify the Licensed Source Code for the sole purpose of studying
# while attending the course
#

"""
daemon.httpadapter
~~~~~~~~~~~~~~~~~

This module provides a http adapter object to manage and persist 
http settings (headers, bodies). The adapter supports both
raw URL paths and RESTful route definitions, and integrates with
Request and Response objects to handle client-server communication.
"""

from .request import Request
from .response import Response

# Import streaprous raw connection functions
from streaprous_socket.streaprous_raw_connection import (
    run_conn_recv,
    run_conn_send,
    close_connection
)


def read_request(conn_recv):
    """FIX (ngoài TODO): read a whole HTTP request, not just one segment.

    The original handle_client_raw called run_conn_recv once, but a browser sends a
    request with a body (a file upload) in many TCP segments. Read until the blank
    line, then read Content-Length bytes of body. The bytes are decoded with
    surrogateescape so a binary body comes back exactly with
    body.encode("utf-8", "surrogateescape").
    """
    data = b""
    while b"\r\n\r\n" not in data:
        chunk = conn_recv()
        if not chunk:
            return ""
        data += chunk
    head, _, body = data.partition(b"\r\n\r\n")
    length = 0
    for line in head.split(b"\r\n")[1:]:
        name, _, value = line.partition(b":")
        if name.strip().lower() == b"content-length":
            length = int(value)
    while len(body) < length:
        chunk = conn_recv()
        if not chunk:
            return ""
        body += chunk
    return (head + b"\r\n\r\n" + body).decode("utf-8", "surrogateescape")

class HttpAdapter:
    """
    A mutable :class:`HTTP adapter <HTTP adapter>` for managing client connections
    and routing requests.

    The `HttpAdapter` class encapsulates the logic for receiving HTTP requests,
    dispatching them to appropriate route handlers, and constructing responses.
    It supports RESTful routing via hooks and integrates with :class:`Request <Request>` 
    and :class:`Response <Response>` objects for full request lifecycle management.

    Attributes:
        ip (str): IP address of the client.
        port (int): Port number of the client.
        conn (socket): Active socket connection.
        connaddr (tuple): Address of the connected client.
        routes (dict): Mapping of route paths to handler functions.
        request (Request): Request object for parsing incoming data.
        response (Response): Response object for building and sending replies.
        conn_info (conn_struct): streaprous connection info for raw socket.
        raw_socket (socket): Raw socket for streaprous communication.
    """

    __attrs__ = [
        "ip",
        "port",
        "conn",
        "connaddr",
        "routes",
        "request",
        "response",
        "conn_info",
        "raw_socket",
    ]

    def __init__(self, ip, port, conn, connaddr, routes):
        """
        Initialize a new HttpAdapter instance.

        :param ip (str): IP address of the client.
        :param port (int): Port number of the client.
        :param conn (socket): Active socket connection.
        :param connaddr (tuple): Address of the connected client.
        :param routes (dict): Mapping of route paths to handler functions.
        """

        #: IP address.
        self.ip = ip
        #: Port.
        self.port = port
        #: Connection
        self.conn = conn
        #: Conndection address
        self.connaddr = connaddr
        #: Routes
        self.routes = routes
        #: Request
        self.request = Request()
        #: Response
        self.response = Response()
        #: streaprous connection info
        self.conn_info = None
        #: raw socket for streaprous communication
        self.raw_socket = None


    def handle_client_raw(self, raw_socket, conn_info, routes):
        """
        Handle an incoming client connection using streaprous raw connection.

        This method reads the request from the raw socket, prepares the request object,
        invokes the appropriate route handler if available, builds the response,
        and sends it back to the client using raw sockets.

        :param raw_socket (socket): The raw socket for communication.
        :param conn_info (conn_struct): The connection info for the client.
        :param routes (dict): The route mapping for dispatching requests.
        """
        # Request handler
        req = self.request
        # Response handler
        resp = self.response

        print("[HttpAdapter] Invoke handle_client_raw for {}:{}".format(conn_info.client_ip, conn_info.client_port))

        # Receive data using streaprous raw connection
        msg = read_request(lambda: run_conn_recv(raw_socket, conn_info))

        if not msg:
            print("[HttpAdapter] No data received or connection closed")
            return

        # Prepare request
        req.prepare(msg, routes)

        # Handle request hook
        if req.hook:
            #
            # TODO (DONE): handle for App hook here
            # The route handler gets (headers, body) and returns the JSON reply body.
            #
            resp._content = req.hook(req.headers, req.body)
            resp.headers['Content-Type'] = 'application/json'
            response = resp.build_response_header(req) + resp._content
        else:
            # Build response - returns bytes
            response = resp.build_response(req)
        
        # Send response using streaprous raw connection
        response = response if isinstance(response, bytes) else response.encode("utf-8")
        print(f"[HttpAdapter] HTTP Response ({len(response)} bytes): {response[:200]}")
        #
        # TODO (DONE) run_conn_send packet
        # run_conn_send returns once the browser has ACKed every byte,
        # so the fixed 5-second wait of the draft is no longer needed.
        run_conn_send(raw_socket, conn_info, response)

        # Close connection with FIN packet
        #
        # TODO (DONE) run_conn_send packet
        close_connection(raw_socket, conn_info)
