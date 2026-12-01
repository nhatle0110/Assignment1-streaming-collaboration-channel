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
daemon.backend
~~~~~~~~~~~~~~~~~

This module provides a backend object to manage and persist backend daemon.
It implements a basic backend server using streaprous_raw_connection for raw socket handling.
It supports handling multiple client connections concurrently and routing requests using a
custom HTTP adapter.

Requirements:
--------------
- streaprous_raw_connection: provides raw socket networking interface.
- threading: Enables concurrent client handling via threads.
- httpadapter: the class for handling HTTP requests.


Notes:
------
- The server create daemon threads for client handling.
- The current implementation error handling is minimal, socket errors are printed to the console.
- The actual request processing is delegated to the HttpAdapter class.

Usage Example:
--------------
>>> create_backend("127.0.0.1", 9000, routes={})

"""

import socket
import threading
import inspect

from .httpadapter import HttpAdapter

# Import streaprous raw connection
from streaprous_socket.streaprous_raw_connection import (
    create_raw_socket,
    accept,
)


# Handle client using streaprous raw connection
def handle_client_raw(server, conn_info, routes):
    """
    Handle client connection using streaprous raw connection.
    
    :param server: Raw socket
    :param conn_info: conn_struct tuple for the established connection
    :param routes (dict): Dictionary of route handlers.
    """
    print("[Backend] Invoke handle_client_raw for {}:{}".format(conn_info.client_ip, conn_info.client_port))
    
    # Create HttpAdapter with connection info
    daemon = HttpAdapter(
        conn_info.server_ip,
        conn_info.server_port,
        None,  # conn not used with raw sockets
        (conn_info.client_ip, conn_info.client_port),
        routes
    )
    
    # Store connection info for use in HttpAdapter
    daemon.conn_info = conn_info
    daemon.raw_socket = server
    
    # Handle client using raw connection
    daemon.handle_client_raw(server, conn_info, routes)


def run_backend(ip, port, routes, interface=None):
    """
    Starts the backend server, binds to the specified IP and port, and listens for incoming
    connections using streaprous_raw_connection (loopback addresses are refused).
    Each connection is handled in a separate thread.

    :param ip (str): IP address to bind the server.
    :param port (int): Port number to listen on.
    :param routes (dict): Dictionary of route handlers.
    :param interface (str, optional): Network interface to bind to. Defaults to platform default.
    """
    print("[Backend] run_backend with routes={}".format(routes))

    # Check if IP is localhost/loopback
    is_localhost = (ip == "127.0.0.1" or ip == "::1" or ip.startswith("127.") or ip == "localhost")
    
    if is_localhost:
        raise ValueError("Invalid localhost address")

    # Auto-detect interface if not provided
    if interface is None:
        from start_backend import detect_interface
        interface = detect_interface(ip)

    # Process socket object using streaprous_raw_connection
    try:
        # Create raw socket
        server = create_raw_socket()
        
        print("[Backend] Listening on port {}".format(port))
        if routes != {}:
            print("[Backend] route settings")
            for key, value in routes.items():
               isCoFunc = ""
               if inspect.iscoroutinefunction(value):
                  isCoFunc += "**ASYNC** "
               print("   + ('{}', '{}'): {}{}".format(key[0], key[1], isCoFunc, str(value)))

        # Main accept loop using streaprous raw connection
        while True:
            # Accept connection using raw socket handshake
            conn_info = accept(server, ip, port, interface)
            
            if conn_info is None:
                continue
                
            print("[Backend] Accepted connection from {}:{}".format(conn_info.client_ip, conn_info.client_port))
            
            # Handle client in a separate thread
            client_thread = threading.Thread(
                target=handle_client_raw,
                args=(server, conn_info, routes),
                daemon=True
            )
            client_thread.start()

    except socket.error as e:
      print("Socket error: {}".format(e))
    except PermissionError:
      print("Permission error: Raw sockets require root privileges (sudo)")
    except Exception as e:
      print("Error: {}".format(e))


def create_backend(ip, port, routes={}, interface=None):
    """
    Entry point for creating and running the backend server.

    :param ip (str): IP address to bind the server.
    :param port (int): Port number to listen on.
    :param routes (dict, optional): Dictionary of route handlers. Defaults to empty dict.
    :param interface (str, optional): Network interface to bind to. Defaults to platform default.
    """

    run_backend(ip, port, routes, interface)
