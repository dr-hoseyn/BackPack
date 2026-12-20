"""Compare Go and managed Rust clients against one Rust hub on Linux loopback."""
import argparse
import contextlib
import secrets
import select
import statistics
import tempfile
from pathlib import Path
import socket
import socketserver
import threading
import time

from backpack import Echo, endpoint, exchange, free_port


class Relay(socketserver.BaseRequestHandler):
    def handle(self):
        front = self.request
        if self.server.block:
            return
        try:
            with socket.create_connection(("127.0.0.1", self.server.hub), 3) as back:
                back.settimeout(None)
                first = True
                while True:
                    readable, _, _ = select.select([front, back], [], [], 15)
                    if not readable:
                        return
                    for src in readable:
                        data = src.recv(65536)
                        if not data:
                            return
                        if first and src is front:
                            if self.server.sni not in data:
                                self.server.bad_name = True
                                return
                            self.server.live[front] = time.monotonic()
                            first = False
                        (back if src is front else front).sendall(data)
        except OSError:
            pass
        finally:
            self.server.live.pop(front, None)


def listener(stack, handler):
    srv = stack.enter_context(socketserver.ThreadingTCPServer(("127.0.0.1", 0), handler))
    srv.daemon_threads = True
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    stack.callback(srv.shutdown)
    return srv


def stable(srv):
    return [s for s, t in srv.live.copy().items() if time.monotonic() - t > 0.4]


def wait_for(predicate, seconds=10):
    until = time.monotonic() + seconds
    while time.monotonic() < until:
        if predicate():
            return
        time.sleep(0.05)
    raise RuntimeError("expected route did not become active")


def recv_exact(stream, n):
    data = bytearray()
    while len(data) < n:
        chunk = stream.recv(n - len(data))
        if not chunk:
            raise RuntimeError("truncated echo")
        data.extend(chunk)
    return data


def measure(user):
    with socket.create_connection(("127.0.0.1", user), 5) as stream:
        stream.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        timings = []
        block = secrets.token_bytes(64)
        for _ in range(80):
            start = time.perf_counter()
            stream.sendall(block)
            if recv_exact(stream, len(block)) != block:
                raise RuntimeError("bad echo")
            timings.append((time.perf_counter() - start) * 1000)
        data = secrets.token_bytes(8 << 20)
        start = time.perf_counter()
        sender = threading.Thread(target=stream.sendall, args=(data,))
        sender.start()
        response = recv_exact(stream, len(data))
        sender.join()
        elapsed = time.perf_counter() - start
        if response != data:
            raise RuntimeError("bad bulk echo")
        return len(data) * 8 / elapsed / 1e6, statistics.median(timings)


def run(binary, engine, case, rounds):
    with contextlib.ExitStack() as stack:
        directory = Path(stack.enter_context(tempfile.TemporaryDirectory()))
        echo = listener(stack, Echo)
        a, b = listener(stack, Relay), listener(stack, Relay)
        hub, user = free_port(), free_port()
        while user == hub:
            user = free_port()
        shared = f'token = "{secrets.token_hex(24)}"\n'
        server = shared + f'bind_addr = "127.0.0.1:{hub}"\nports = ["127.0.0.1:{user}={echo.server_address[1]}"]\n'
        routes = []
        for idx, relay in enumerate((a, b)):
            relay.hub, relay.live, relay.block, relay.bad_name = hub, {}, False, False
            relay.sni = f"edge{idx}.example".encode()
            routes.append(f"route{idx}.invalid:{relay.server_address[1]}")
        client = shared + f'remote_addr = "{routes[0]}"\nconnection_pool = 4\nretry_interval = 1\n'
        if case != "routes":
            client += f'fallback_addrs = ["{routes[1]}"]\n{case} = true\n'
        for idx, route in enumerate(routes[:1] if case == "routes" else routes):
            client += f'[client.wssmux_routes."{route}"]\nedge_ip = "127.0.0.1"\nserver_name = "edge{idx}.example"\n'
        s = stack.enter_context(endpoint(binary, directory, "server", "rust", server))
        time.sleep(0.4)
        c = stack.enter_context(endpoint(binary, directory, "client", engine, client))
        exchange(user, (s, c))
        if case == "load_balance":
            wait_for(lambda: len(stable(a)) >= 2 and len(stable(b)) >= 2)
        elif case == "health_failover":
            wait_for(lambda: len(stable(a)) >= 3)
            # Refuse new primary handshakes but preserve control and data.
            # Wait for the authenticated scoring pass, then drop below the pool floor.
            a.block = True
            time.sleep(7)
            if stable(b):
                raise RuntimeError("health switch migrated existing carriers")
            a.block = False
            survivors = stable(a)[:2]
            for carrier in stable(a)[2:]:
                carrier.shutdown(socket.SHUT_RDWR)
            wait_for(lambda: stable(b))
            if not all(sock in stable(a) for sock in survivors):
                raise RuntimeError("lost primary control or surviving carriers")
            exchange(user, (s, c))
        if a.bad_name or b.bad_name:
            raise RuntimeError("wrong TLS name")
        samples = [measure(user) for _ in range(rounds)]
        print(case, engine, "live", len(stable(a)), len(stable(b)),
              "Mbps/RTT_ms", [(round(m, 1), round(r, 3)) for m, r in samples], flush=True)
        return tuple(statistics.median(values) for values in zip(*samples))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--go-first", action="store_true")
    args = parser.parse_args()
    if args.rounds < 1:
        parser.error("--rounds must be positive")
    for feature in ("health_failover", "routes", "load_balance"):
        results = {}
        for implementation in (("go", "rust") if args.go_first else ("rust", "go")):
            results[implementation] = run(args.binary.resolve(), implementation, feature, args.rounds)
        for metric, go, rust in zip(("Mbps", "RTT_ms"), results["go"], results["rust"]):
            print(f"{feature} median {metric} Go={go:.3f} Rust={rust:.3f} "
                  f"Rust vs Go={100 * (rust / go - 1):+.1f}%", flush=True)
