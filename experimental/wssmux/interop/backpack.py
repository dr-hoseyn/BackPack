"""Exercise the packaged Linux executable with ordinary TOML on loopback."""
import argparse
import contextlib
import os
from pathlib import Path
import secrets
import socket
import socketserver
import subprocess
import tempfile
import threading
import time


class Echo(socketserver.BaseRequestHandler):
    def handle(self):
        while data := self.request.recv(65536):
            self.request.sendall(data)


class DatagramEcho(socketserver.BaseRequestHandler):
    def handle(self):
        message, sock = self.request
        sock.sendto(message, self.client_address)


def udp_exchange(port):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.settimeout(4)
        for size in (43, 8193, 512):
            msg = secrets.token_bytes(size)
            sock.sendto(msg, ("127.0.0.1", port))
            response = sock.recv(65535)
            if response != msg:
                raise RuntimeError(f"UDP echo differs, sent {size} received {len(response)}")


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


@contextlib.contextmanager
def endpoint(binary, directory, role, engine, config, expect_probe_failure=False, *, system_ca=None):
    path = directory / (role + ".toml")
    path.write_text(f'[{role}]\ntransport = "wssmux"\nskip_optz = true\n' + config)
    env = {k: v for k, v in os.environ.items() if not k.startswith(("BP_", "W7_"))}
    if system_ca is not None:
        env["SSL_CERT_FILE"] = str(system_ca)
    elif engine == "go":
        env["BP_WSSMUX_ENGINE"] = "go"
    with tempfile.TemporaryFile() as log:
        proc = subprocess.Popen([binary, "-c", path], env=env, cwd=directory,
                                stdout=log, stderr=subprocess.STDOUT)
        try:
            yield proc
        finally:
            proc.terminate()
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
                raise
            log.seek(0)
            output = log.read().decode(errors="replace")
            if expect_probe_failure and "authenticated WSSMux probe failed" not in output:
                raise RuntimeError("client did not reject unauthenticated peer")
            if (f"engine={engine}" not in output
                    or (engine == "rust" and "engine=go" in output)
                    or ("worker:" in output and "exit status" in output)):
                raise RuntimeError(f"{role} did not run {engine}\n{output[-1400:]}")


def exchange(port, processes):
    end = time.monotonic() + 22
    while time.monotonic() < end:
        if any(p.poll() is not None for p in processes):
            raise RuntimeError("endpoint stopped")
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=2) as stream:
                stream.settimeout(4)
                message = secrets.token_bytes(32769)
                stream.sendall(message)
                response = stream.makefile("rb").read(len(message))
                if response == message:
                    return
                if response:
                    raise RuntimeError("corrupt payload")
        except OSError:
            pass
        time.sleep(0.15)
    raise RuntimeError("no verified echo")


def interruption(binary, directory, server_config, client_config, user):
    # Use a raw backend so each side can observe the TCP end condition.
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        listener.listen()
        listener.settimeout(5)
        target = listener.getsockname()[1]
        port = free_port()
        while f":{port}" in server_config:
            port = free_port()
        config = server_config.replace("ports = [", f'ports = ["127.0.0.1:{port}={target}", ')
        for role in ("client", "server"):
            with endpoint(binary, directory, "server", "rust", config) as server, \
                    endpoint(binary, directory, "client", "rust", client_config) as client:
                exchange(user, (server, client))
                with socket.create_connection(("127.0.0.1", user), 5) as normal:
                    data = secrets.token_bytes(32769)
                    normal.sendall(data)
                    normal.shutdown(socket.SHUT_WR)
                    with normal.makefile("rb") as response:
                        if response.read(len(data) + 1) != data:
                            raise RuntimeError("half-close did not preserve response and EOF")
                with socket.create_connection(("127.0.0.1", port), 5) as user_socket, \
                        listener.accept()[0] as backend:
                    backend.settimeout(5)
                    user_socket.sendall(b"x")
                    if backend.recv(1) != b"x":
                        raise RuntimeError("request prefix missing")
                    backend.sendall(b"y")
                    if user_socket.recv(1) != b"y":
                        raise RuntimeError("response prefix missing")
                    proc, reader = (client, user_socket) if role == "client" else (server, backend)
                    proc.terminate()
                    proc.wait(timeout=10)
                    try:
                        reader.recv(1)
                    except ConnectionResetError:
                        continue
                    raise RuntimeError(f"{role} loss appeared as a completed stream")
    print("PASS interrupted streams reset in both directions", flush=True)


def backup_addresses(binary, directory, target):
    ports = set()
    while len(ports) < 3:
        ports.add(free_port())
    primary, backup, user = ports
    shared = f'token = "{secrets.token_hex(24)}"\n'
    config = shared + f'remote_addr = "127.0.0.1:{primary}"\nretry_interval = 1\n'
    config += f'fallback_addrs = ["127.0.0.1:{backup}"]\n'
    # Keep one client alive across both cuts. Each new server generates a
    # fresh certificate, so reusing a previous hub's pin must fail.
    with endpoint(binary, directory, "client", "rust", config) as client:
        for hub in (primary, backup, primary):
            server = shared + f'bind_addr = "127.0.0.1:{hub}"\nports = ["127.0.0.1:{user}={target}"]\n'
            with endpoint(binary, directory, "server", "rust", server) as proc:
                exchange(user, (proc, client))
    print("PASS Rust primary -> backup -> primary with fresh pins", flush=True)


def compatibility(binary, directory, target):
    # The server certificate is trusted by only one source at a time.
    for name in ("server", "other"):
        subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes",
                        "-subj", "/CN=localhost", "-addext", "subjectAltName=IP:127.0.0.1",
                        "-days", "1", "-keyout", name + ".key", "-out", name + ".pem"],
                       cwd=directory, check=True, stderr=subprocess.PIPE)
    hub, user = free_port(), free_port()
    while hub == user:
        user = free_port()
    shared = f'token = "{secrets.token_hex(24)}"\n'
    server = shared + f'bind_addr = ":{hub}"\nports = ["{user}={target}"]\n'
    server += f'tls_cert = "{directory}/server.pem"\ntls_key = "{directory}/server.key"\n'
    client = shared + f'remote_addr = "127.0.0.1:{hub}"\nconnection_pool = 2\nretry_interval = 1\n'
    for system, extra in (("server", "other"), ("other", "server")):
        config = client + f'wss_ca_file = "{directory}/{extra}.pem"\n'
        with endpoint(binary, directory, "server", "rust", server) as s, \
                endpoint(binary, directory, "client", "go", config,
                         system_ca=directory / (system + ".pem")) as c:
            exchange(user, (c, s))
    print("PASS wildcard IPv4 echo with system and additional CA roots", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("executable", type=Path)
    binary = parser.parse_args().executable.resolve(strict=True)
    with tempfile.TemporaryDirectory() as tmp, socketserver.ThreadingTCPServer(("127.0.0.1", 0), Echo) as echo:
        threading.Thread(target=echo.serve_forever, daemon=True).start()
        udp = socketserver.UDPServer(echo.server_address, DatagramEcho)
        udp.max_packet_size = 65535
        threading.Thread(target=udp.serve_forever, daemon=True).start()
        directory = Path(tmp)
        compatibility(binary, directory, echo.server_address[1])
        backup_addresses(binary, directory, echo.server_address[1])
        for server, client in [("rust", "rust"), ("go", "rust"), ("rust", "go")]:
            hub, user = free_port(), free_port()
            while user == hub:
                user = free_port()
            shared = f'token = "{secrets.token_hex(24)}"\n'
            if server == client:
                shared += ("mux_version = 2\nmux_recievebuffer = 16777216\n"
                           "mux_streambuffer = 8388608\nso_rcvbuf = 8388608\nso_sndbuf = 8388608\n")
            server_config = shared + f'bind_addr = "127.0.0.1:{hub}"\nports = ["127.0.0.1:{user}={echo.server_address[1]}"]\n'
            client_config = shared + f'remote_addr = "127.0.0.1:{hub}"\nconnection_pool = 2\nretry_interval = 1\n'
            if server == "go":
                server_config += "accept_udp = true\n"
            if server == client:
                # The default client must authenticate a self-signed endpoint
                # before its certificate can be passed to a worker.
                with endpoint(binary, directory, "server", server, server_config) as s:
                    for _ in range(80):
                        try:
                            socket.create_connection(("127.0.0.1", hub), timeout=1).close()
                            break
                        except OSError:
                            time.sleep(0.05)
                    wrong = client_config.replace(shared, f'token = "{secrets.token_hex(24)}"\n')
                    with endpoint(binary, directory, "client", client, wrong, True) as bad:
                        with socket.create_connection(("127.0.0.1", user), timeout=3) as sock:
                            sock.sendall(b"must not echo")
                            sock.settimeout(4)
                            try:
                                if sock.recv(32):
                                    raise RuntimeError("unauthenticated echo")
                            except (TimeoutError, ConnectionResetError):
                                pass
                        if s.poll() is not None or bad.poll() is not None:
                            raise RuntimeError("endpoint stopped during negative check")
                print("PASS wrong token rejected", flush=True)
                interruption(binary, directory, server_config, client_config, user)
            with endpoint(binary, directory, "client", client, client_config) as c:
                for _ in range(2 if server == client else 1):
                    with endpoint(binary, directory, "server", server, server_config) as s:
                        exchange(user, (c, s))
                        exchange(user, (c, s))
                        if server == "go":
                            udp_exchange(user)
            print("PASS server", server, "client", client, flush=True)
        udp.shutdown()
        udp.server_close()
        echo.shutdown()


if __name__ == "__main__":
    main()
