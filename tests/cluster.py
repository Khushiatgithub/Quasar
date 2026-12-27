"""Real processes: `Cluster` starts them, `Client` talks to them the way a Redis client would."""
import os
import socket
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SERVER = ROOT / "build" / ("quasar.exe" if os.name == "nt" else "quasar")


class Lost(Exception):
    """No usable answer: the connection broke, timed out, or the node said it is not the leader."""


class Connection:
    def __init__(self, port, timeout=2.0):
        try:
            # Windows retries for seconds when nothing listens; on one computer 0.1 s is plenty.
            self.socket = socket.create_connection(("127.0.0.1", port), 0.1)
            self.socket.settimeout(timeout)
        except OSError as e:
            raise Lost(str(e)) from e
        self.socket.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.file = self.socket.makefile("rb")

    def close(self):
        self.file.close()
        self.socket.close()

    def send(self, *commands):
        out = b""
        for command in commands:
            words = [w if isinstance(w, bytes) else str(w).encode() for w in command]
            out += b"*%d\r\n" % len(words) + b"".join(b"$%d\r\n%s\r\n" % (len(w), w) for w in words)
        try:
            self.socket.sendall(out)
        except OSError as e:
            raise Lost(str(e)) from e

    def read(self):
        try:
            line = self.file.readline()
            if not line.endswith(b"\r\n"):
                raise Lost("connection closed")
            kind, rest = line[:1], line[1:-2]
            if kind == b"$":
                if rest == b"-1":
                    return None
                data = self.file.read(int(rest) + 2)
                if len(data) != int(rest) + 2:
                    raise Lost("connection closed")
                return data[:-2]
            if kind == b"*":
                return [self.read() for _ in range(int(rest))]
            if kind == b"-":
                raise Lost(rest.decode())
            return int(rest) if kind == b":" else rest.decode()
        except OSError as e:
            raise Lost(str(e)) from e

    def ask(self, *command):
        self.send(command)
        return self.read()


class Cluster:
    def __init__(self, folder, nodes=3, extra=()):
        self.folder, self.extra = Path(folder), list(extra)
        holders = [socket.create_server(("127.0.0.1", 0)) for _ in range(nodes)]
        self.ports = [s.getsockname()[1] for s in holders]
        for s in holders:
            s.close()
        self.processes = [None] * nodes
        for i in range(nodes):
            self.start(i)

    def start(self, i):
        with open(self.folder / f"node{i}.txt", "ab") as log:
            self.processes[i] = subprocess.Popen(
                [str(SERVER), "--id", str(i), "--nodes", ",".join(f"127.0.0.1:{p}" for p in self.ports),
                 "--data", str(self.folder / f"data{i}"), *self.extra], stdout=log, stderr=log)

    def kill(self, i):
        self.processes[i].kill()  # no chance to clean up
        self.processes[i].wait()

    def stop(self):
        for i, p in enumerate(self.processes):
            if p.poll() is None:
                self.kill(i)

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.stop()

    def info(self, i):
        c = Connection(self.ports[i], 1)
        try:
            return dict(line.split(":", 1) for line in c.ask("INFO").decode().split())
        finally:
            c.close()

    def leader(self, timeout=10):
        end = time.monotonic() + timeout
        while time.monotonic() < end:
            for i, p in enumerate(self.processes):
                try:
                    if p.poll() is None and self.info(i)["role"] == "leader":
                        Connection(self.ports[i]).ask("GET", "x")  # proves that a majority agrees
                        return i
                except Lost:
                    pass
            time.sleep(0.02)
        raise TimeoutError("no leader")


class Client:
    """Keeps trying nodes until one answers, following hints about who leads."""

    def __init__(self, cluster):
        self.cluster, self.connection, self.port = cluster, None, cluster.ports[0]

    def ask(self, *command, timeout=15):
        end = time.monotonic() + timeout
        while True:
            try:
                if not self.connection:
                    self.connection = Connection(self.port, 1)
                return self.connection.ask(*command)
            except Lost as e:
                if self.connection:
                    self.connection.close()
                    self.connection = None
                words = str(e).split()
                if words[:1] == ["MOVED"]:
                    self.port = int(words[2].rsplit(":", 1)[1])
                else:
                    ports = self.cluster.ports
                    self.port = ports[(ports.index(self.port) + 1) % len(ports)]
                    time.sleep(0.005)
                if time.monotonic() > end:
                    raise
