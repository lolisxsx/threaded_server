#!/usr/bin/env python3
"""Клиент: отправляет несколько строк и печатает ответы сервера."""
import socket
import sys
import time

name = sys.argv[1] if len(sys.argv) > 1 else "client"
port = int(sys.argv[2]) if len(sys.argv) > 2 else 5555

with socket.create_connection(("127.0.0.1", port), timeout=10) as sock:
    replies = sock.makefile("r", encoding="utf-8")
    for i in range(1, 4):
        sock.sendall(f"{name} message {i}\n".encode())
        print(f"{name} <- {replies.readline().strip()}", flush=True)
        time.sleep(0.2)
