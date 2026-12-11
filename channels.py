"""
Real-socket helpers.

UdpDiscoveryChannel  - how heartbeats travel (used by Membership).
    mode="localhost": for running several peers on ONE machine. Each instance
                      binds the first free port in 50000..50009 and sends every
                      heartbeat to all of those ports on 127.0.0.1. Works on
                      Windows/Linux/macOS with no special network setup.
    mode="broadcast": for a real LAN. Everyone binds the same port with
                      SO_REUSEADDR and sends to the broadcast address. Add
                      known_hosts=["192.168.1.20"] as a fallback when the
                      Wi-Fi blocks broadcast (heartbeats are also sent there).

PlainUdpTransport    - a STAND-IN for A's RUDPSocket with the same interface
    (send / on_message / local_addr) but NO reliability. Only for trying things
    out on real sockets before A's code is ready.
"""
import logging
import socket
import threading

import config

log = logging.getLogger("channels")


class UdpDiscoveryChannel:
    def __init__(self, mode="localhost", port=config.DISCOVERY_PORT,
                 span=config.DISCOVERY_PORT_SPAN,
                 broadcast_addr=config.BROADCAST_ADDR, known_hosts=(), extra_broadcast=()):
        assert mode in ("localhost", "broadcast")
        self.mode, self.port, self.span = mode, port, span
        self.broadcast_addr = broadcast_addr
        self.known_hosts = list(known_hosts)
        self.extra_broadcast = list(extra_broadcast)   # e.g. 192.168.43.255
        self._cb = None
        self._sock = None
        self._targets = []
        self._stop = threading.Event()
        self._thread = None
        self.local_addr = None

    def on_receive(self, cb):
        self._cb = cb

    def start(self):
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        if self.mode == "broadcast":
            s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            if hasattr(socket, "SO_REUSEPORT"):
                try:
                    s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)
                except OSError:
                    pass
            s.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
            s.bind(("", self.port))
            hosts = [self.broadcast_addr] + self.extra_broadcast + self.known_hosts
            self._targets = []
            for h in hosts:                      # no duplicates, order kept
                if (h, self.port) not in self._targets:
                    self._targets.append((h, self.port))
        else:
            for p in range(self.port, self.port + self.span):
                try:
                    s.bind(("127.0.0.1", p))
                    break
                except OSError:
                    continue
            else:
                s.close()
                raise RuntimeError("no free discovery port in range")
            self._targets = [("127.0.0.1", p)
                             for p in range(self.port, self.port + self.span)]
        s.settimeout(0.2)
        self._sock = s
        self.local_addr = s.getsockname()
        self._thread = threading.Thread(target=self._loop, daemon=True, name="discovery-rx")
        self._thread.start()

    def broadcast(self, data):
        if self._sock is None:
            return
        for target in self._targets:
            try:
                self._sock.sendto(data, target)
            except OSError:
                pass            # e.g. network unreachable; try again next heartbeat

    def stop(self):
        self._stop.set()
        if self._thread:
            self._thread.join(timeout=1.0)
        if self._sock:
            self._sock.close()
            self._sock = None

    def _loop(self):
        while not self._stop.is_set():
            try:
                data, addr = self._sock.recvfrom(65535)
            except socket.timeout:
                continue
            except ConnectionResetError:
                continue        # Windows reports ICMP "port unreachable" this way
            except OSError:
                break
            if self._cb:
                try:
                    self._cb(addr, data)
                except Exception:
                    log.exception("discovery callback failed")


class PlainUdpTransport:
    """Unreliable stand-in for A's RUDPSocket (same interface)."""

    def __init__(self, host="127.0.0.1", port=0):
        self._sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self._sock.bind((host, port))
        self._sock.settimeout(0.2)
        self.local_addr = self._sock.getsockname()
        self._cb = None
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._loop, daemon=True, name="udp-rx")
        self._thread.start()

    def send(self, addr, data):
        try:
            self._sock.sendto(data, addr)
        except OSError:
            pass

    def on_message(self, cb):
        self._cb = cb

    def close(self):
        self._stop.set()
        self._thread.join(timeout=1.0)
        self._sock.close()

    def _loop(self):
        while not self._stop.is_set():
            try:
                data, addr = self._sock.recvfrom(65535)
            except socket.timeout:
                continue
            except ConnectionResetError:
                continue
            except OSError:
                break
            if self._cb:
                try:
                    self._cb(addr, data)
                except Exception:
                    log.exception("transport callback failed")
