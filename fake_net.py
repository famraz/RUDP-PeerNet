"""
FakeNetwork: an in-memory "internet" for testing WITHOUT A's real RUDP.

It can drop, duplicate, delay and reorder packets, so you can prove your
modules survive a nasty network. Two kinds of endpoint:

  net.transport(addr)  -> FakeTransport          (stand-in for A's RUDPSocket)
        .send(addr, bytes)   .on_message(cb(addr, bytes))   .local_addr
  net.channel(addr)    -> FakeBroadcastChannel   (stand-in for UDP broadcast)
        .broadcast(bytes)    .on_receive(cb(addr, bytes))   .start() .stop()
"""
import heapq
import itertools
import random
import threading
import time


class FakeNetwork:
    def __init__(self, loss=0.0, dup=0.0, reorder=0.0, delay=(0.0, 0.002), seed=None):
        self.loss, self.dup, self.reorder, self.delay = loss, dup, reorder, delay
        self._rng = random.Random(seed)
        self._transports = {}
        self._channels = {}
        self._heap = []
        self._counter = itertools.count()
        self._cv = threading.Condition()
        self._closed = False
        self.sent = self.dropped = self.duplicated = 0
        self._thread = threading.Thread(target=self._run, daemon=True, name="fakenet")
        self._thread.start()

    # -- endpoints -----------------------------------------------------------
    def transport(self, addr):
        t = FakeTransport(self, addr)
        self._transports[addr] = t
        return t

    def channel(self, addr):
        c = FakeBroadcastChannel(self, addr)
        self._channels[addr] = c
        return c

    def close(self):
        with self._cv:
            self._closed = True
            self._cv.notify_all()

    # -- internals -----------------------------------------------------------
    def _enqueue(self, fn, src, data):
        with self._cv:
            self.sent += 1
            if self._rng.random() < self.loss:
                self.dropped += 1
                return
            copies = 1
            if self._rng.random() < self.dup:
                copies = 2
                self.duplicated += 1
            for _ in range(copies):
                d = self._rng.uniform(*self.delay)
                if self._rng.random() < self.reorder:
                    d += self._rng.uniform(0, 0.03)
                heapq.heappush(self._heap,
                               (time.monotonic() + d, next(self._counter), fn, src, data))
            self._cv.notify()

    def _unicast(self, src, dst, data):
        self._enqueue(lambda s, d: self._deliver_unicast(dst, s, d), src, data)

    def _broadcast(self, src, data):
        for dst in list(self._channels):
            self._enqueue(lambda s, d, dst=dst: self._deliver_broadcast(dst, s, d), src, data)

    def _deliver_unicast(self, dst, src, data):
        t = self._transports.get(dst)
        if t and not t._dead and t._cb:
            t._cb(src, data)

    def _deliver_broadcast(self, dst, src, data):
        c = self._channels.get(dst)
        if c and not c._dead and c._cb:
            c._cb(src, data)

    def _run(self):
        while True:
            with self._cv:
                while True:
                    if self._closed:
                        return
                    if self._heap:
                        wait = self._heap[0][0] - time.monotonic()
                        if wait <= 0:
                            break
                        self._cv.wait(wait)
                    else:
                        self._cv.wait()
                _, _, fn, src, data = heapq.heappop(self._heap)
            try:
                fn(src, data)
            except Exception:
                pass


class FakeTransport:
    def __init__(self, net, addr):
        self._net = net
        self.local_addr = addr
        self._cb = None
        self._dead = False

    def send(self, addr, data):
        if not self._dead:
            self._net._unicast(self.local_addr, addr, data)

    def on_message(self, cb):
        self._cb = cb

    def close(self):
        self._dead = True


class FakeBroadcastChannel:
    def __init__(self, net, addr):
        self._net = net
        self.local_addr = addr
        self._cb = None
        self._dead = False

    def start(self):
        self._dead = False

    def stop(self):
        self._dead = True

    def on_receive(self, cb):
        self._cb = cb

    def broadcast(self, data):
        if not self._dead:
            self._net._broadcast(self.local_addr, data)
