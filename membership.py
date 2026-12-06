"""
MODULE 1 - Discovery and membership.

What it does, in plain words:
  * every second it shouts "I'm alive" (a HEARTBEAT) to everyone on the network;
  * it listens for other peers' heartbeats and keeps a table of who is alive;
  * a peer that stops shouting for ~3.5 s is declared crashed and removed;
  * a peer that says goodbye (LEAVE) is removed immediately;
  * it tells other modules about joins and leaves through callbacks.

Public API (the "Membership contract"):
    m = Membership(my_id, name, listen_port, channel)
    m.start() / m.stop(graceful=True)
    m.get_peers()      -> {peer_id: (ip, port)}      (never includes yourself)
    m.on_join(cb)      -> cb(peer_id)
    m.on_leave(cb)     -> cb(peer_id, reason)        reason: leave|timeout|restart
Extra helpers: get_name(pid), wait_for_peers(n, timeout),
               add_heartbeat_provider(fn), on_heartbeat(cb)
"""
import logging
import random
import threading
import time

import config
from messages import MsgType, decode, encode

log = logging.getLogger("membership")


def new_peer_id():
    """Random unsigned 32-bit id (fits the spec's 4-byte Sender ID field)."""
    return random.getrandbits(32) or 1


class _Peer:
    __slots__ = ("peer_id", "name", "addr", "session", "last_seen")

    def __init__(self, peer_id, name, addr, session, last_seen):
        self.peer_id, self.name, self.addr = peer_id, name, addr
        self.session, self.last_seen = session, last_seen


class Membership:
    def __init__(self, my_id, name, listen_port, channel,
                 interval=config.HEARTBEAT_INTERVAL, timeout=config.PEER_TIMEOUT,
                 clock=time.monotonic):
        self.my_id = my_id
        self.name = name
        self.listen_port = listen_port        # port of the DATA transport (A's RUDP)
        self.interval = interval
        self.timeout = timeout
        # "session" changes every time this program starts, so others can tell a
        # restarted peer from the old one that used the same id.
        self.session = int(time.time() * 1000)
        self._channel = channel
        self._clock = clock
        self._peers = {}                      # peer_id -> _Peer
        self._names = {}                      # remembered names (even after leaving)
        self._left = {}                       # peer_id -> (session, ignore_until)
        self._lock = threading.Lock()
        self._cv = threading.Condition(self._lock)
        self._join_cbs, self._leave_cbs, self._hb_cbs = [], [], []
        self._providers = []
        self._stop = threading.Event()
        self._threads = []

    # ---- public API --------------------------------------------------------
    def on_join(self, cb):
        self._join_cbs.append(cb)

    def on_leave(self, cb):
        self._leave_cbs.append(cb)

    def on_heartbeat(self, cb):
        """cb(peer_id, payload) after every heartbeat (used by Chat for tail-loss)."""
        self._hb_cbs.append(cb)

    def add_heartbeat_provider(self, fn):
        """fn() -> dict of extra fields to put in OUR heartbeat."""
        self._providers.append(fn)

    def get_peers(self):
        with self._lock:
            return {pid: p.addr for pid, p in self._peers.items()}

    def get_name(self, peer_id):
        with self._lock:
            return self._names.get(peer_id, "peer-%d" % peer_id)

    def wait_for_peers(self, n, timeout=None):
        with self._cv:
            return self._cv.wait_for(lambda: len(self._peers) >= n, timeout)

    def start(self):
        self._channel.on_receive(self._on_packet)
        self._channel.start()
        for target, name in ((self._heartbeat_loop, "hb-send"),
                             (self._reaper_loop, "hb-reaper")):
            t = threading.Thread(target=target, daemon=True, name=name)
            t.start()
            self._threads.append(t)

    def stop(self, graceful=True):
        """graceful=True announces LEAVE; graceful=False simulates a crash."""
        self._stop.set()
        for t in self._threads:
            t.join(timeout=1.0)
        if graceful:
            pkt = encode(MsgType.LEAVE, self.my_id, {"session": self.session})
            for _ in range(config.LEAVE_REPEATS):
                self._channel.broadcast(pkt)
                time.sleep(0.05)
        self._channel.stop()

    # ---- background threads ------------------------------------------------
    def _heartbeat_loop(self):
        while not self._stop.is_set():
            self._send_heartbeat()
            self._stop.wait(self.interval * random.uniform(0.9, 1.1))

    def _send_heartbeat(self):
        payload = {"name": self.name, "port": self.listen_port, "session": self.session}
        for provider in self._providers:
            try:
                payload.update(provider())
            except Exception:
                log.exception("heartbeat provider failed")
        self._channel.broadcast(encode(MsgType.HEARTBEAT, self.my_id, payload))

    def _reaper_loop(self):
        while not self._stop.wait(self.interval / 4):
            now = self._clock()
            with self._lock:
                dead = [pid for pid, p in self._peers.items()
                        if now - p.last_seen > self.timeout]
                for pid in dead:
                    del self._peers[pid]
            for pid in dead:
                log.info("peer %s timed out", pid)
                self._fire(self._leave_cbs, pid, "timeout")

    # ---- incoming packets --------------------------------------------------
    def _on_packet(self, src, data):
        try:
            msg = decode(data)
        except ValueError:
            return
        if msg.sender == self.my_id:
            return                            # our own broadcast echoed back
        if msg.type == MsgType.HEARTBEAT:
            self._handle_heartbeat(msg, src)
        elif msg.type == MsgType.LEAVE:
            self._handle_leave(msg)

    def _handle_heartbeat(self, msg, src):
        p = msg.payload
        try:
            port, session = int(p["port"]), int(p["session"])
        except (KeyError, TypeError, ValueError):
            return
        addr = (src[0], port)
        now = self._clock()
        events = []
        with self._cv:
            gone = self._left.get(msg.sender)
            if gone and gone[0] == session and now < gone[1]:
                return                        # late heartbeat from a peer that said LEAVE
            peer = self._peers.get(msg.sender)
            if peer is not None and peer.session != session:
                if session < peer.session:
                    return                    # stale packet from an older incarnation
                del self._peers[msg.sender]   # same id, new session => it restarted
                events.append("restart")
                peer = None
            if peer is None:
                self._peers[msg.sender] = _Peer(msg.sender, p.get("name", "?"),
                                                addr, session, now)
                self._names[msg.sender] = p.get("name", "?")
                events.append("join")
                self._cv.notify_all()
            else:
                peer.last_seen = now
                peer.addr = addr
        for ev in events:                     # callbacks run OUTSIDE the lock
            if ev == "restart":
                self._fire(self._leave_cbs, msg.sender, "restart")
            else:
                log.info("peer %s (%s) joined", msg.sender, p.get("name"))
                self._fire(self._join_cbs, msg.sender)
        self._fire(self._hb_cbs, msg.sender, p)

    def _handle_leave(self, msg):
        session = msg.payload.get("session")
        with self._cv:
            peer = self._peers.get(msg.sender)
            if peer is None or (session is not None and session != peer.session):
                return
            del self._peers[msg.sender]
            self._left[msg.sender] = (peer.session, self._clock() + self.timeout * 2)
        log.info("peer %s left", msg.sender)
        self._fire(self._leave_cbs, msg.sender, "leave")

    @staticmethod
    def _fire(callbacks, *args):
        for cb in list(callbacks):
            try:
                cb(*args)
            except Exception:
                log.exception("membership callback failed")
