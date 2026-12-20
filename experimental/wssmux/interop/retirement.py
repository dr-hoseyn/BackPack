"""Check that the integrated Linux WSSMux pool shrinks without losing users."""
import argparse
import contextlib
import json
from pathlib import Path
import secrets
import socket
import socketserver
import tempfile
import threading
import time

from backpack import Echo, endpoint, exchange, free_port


def connections(port):
    # Count the accepting end only. Include neither LISTEN nor TIME_WAIT.
    address = f"0100007F:{port:04X}"
    with open("/proc/net/tcp", encoding="ascii") as table:
        return sum(row[1] == address and row[3] == "01"
                   for row in map(str.split, table))


def verify(stream):
    msg = secrets.token_bytes(64)
    stream.sendall(msg)
    response = bytearray()
    while len(response) < len(msg):
        part = stream.recv(len(msg) - len(response))
        if not part:
            break
        response.extend(part)
    if response != msg:
        raise RuntimeError("retained user lost its connection")


def check(binary, directory, backend, client):
    hub, user = free_port(), free_port()
    while hub == user:
        user = free_port()
    floor = 2
    shared = f'token = "{secrets.token_hex(24)}"\nmux_version = 2\n'
    server_config = shared + (
        f'bind_addr = "127.0.0.1:{hub}"\nports = ["127.0.0.1:{user}={backend}"]\n'
        'mux_con = 8\nwssmux_max_sessions = 12\n')
    client_config = shared + (
        f'remote_addr = "127.0.0.1:{hub}"\nconnection_pool = {floor}\n'
        'wsmux_max_sessions = 12\nretry_interval = 1\n')
    with endpoint(binary, directory, "server", "rust", server_config) as s, \
            endpoint(binary, directory, "client", client, client_config) as c:
        exchange(user, (c, s))
        with contextlib.ExitStack() as users:
            def connect():
                return users.enter_context(socket.create_connection(("127.0.0.1", user), 5))

            quiet, active = connect(), connect()
            verify(quiet)
            verify(active)
            # Queue the entire burst before waiting for individual echoes.
            burst = [connect() for _ in range(54)]
            for stream in burst:
                verify(stream)
            peak = connections(hub) - 1  # one persistent control connection
            if peak < 7:
                raise RuntimeError(f"pool did not grow: {peak}")
            print(f"{client} peak={peak}", flush=True)
            for stream in burst:
                stream.close()
            start = time.monotonic()
            while time.monotonic() - start < 80:
                verify(active)
                current = connections(hub) - 1
                if current < floor:
                    raise RuntimeError(f"pool below floor: {current}")
                if current == floor:
                    if time.monotonic() - start < 55:
                        raise RuntimeError("pool retired carriers too early")
                    break
                time.sleep(1)
            else:
                raise RuntimeError(f"pool still has {current} carriers, expected {floor}")
            verify(quiet)
            verify(active)
            # Retirement spans at least one 30s metrics interval. A live
            # control must remain visible through churn on the data links.
            for role in ("server", "client"):
                if role == "client" and client != "rust":
                    continue
                snapshot = json.loads((directory / f"{role}.metrics.json").read_text())
                if snapshot.get("connected") is not True or not snapshot.get("peer"):
                    raise RuntimeError(f"{role} lost control peer in metrics")
            # Exercise expansion again after retirement.
            for _ in range(16):
                verify(connect())
            print(f"PASS {client} floor={floor} quiet and active users survived, pool grew again")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("executable", type=Path)
    parser.add_argument("--client", choices=["rust", "go"], default="rust")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as tmp, socketserver.ThreadingTCPServer(("127.0.0.1", 0), Echo) as echo:
        threading.Thread(target=echo.serve_forever, daemon=True).start()
        try:
            check(args.executable.resolve(strict=True), Path(tmp), echo.server_address[1], args.client)
        finally:
            echo.shutdown()
