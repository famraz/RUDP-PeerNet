"""
MODULE 2 - Group chat (ordered, no duplicates, survives packet loss).

Idea in plain words:
  * Every message a peer sends gets a number: 1, 2, 3 ... (per sender).
  * A receiver keeps, for each sender, "the next number I expect".
      - number == expected -> deliver it, then deliver any buffered follow-ups
      - number <  expected -> already delivered: it is a duplicate, drop it
      - number >  expected -> something is missing: buffer it (hold-back queue)
                              and ask the sender for the gap (CHAT_NACK)
  * The sender keeps its last N messages so it can retransmit on request.
  * Heartbeats carry "my latest chat number", so a receiver notices when the
    LAST message was lost (no later message would reveal that gap).

Public API:
    chat = Chat(my_id, router, membership)
    chat.start() / chat.stop()
    chat.send("hello")                 -> returns the sequence number used
    chat.on_chat(cb)                   -> cb(sender_id, text, timestamp)
    chat.stats                         -> counters for the report graphs
"""
import logging
import queue
import threading
import time
from collections import Counter, OrderedDict

import config
from messages import MsgType

log = logging.getLogger("chat")


class _RxState:
    """Receive-side bookkeeping for ONE sender."""
    __slots__ = ("session", "next_expected", "holdback", "highest_seen", "last_nack")

    def __init__(self, session, next_expected):
        self.session = session
        self.next_expected = next_expected
        self.holdback = {}              # seq -> (text, ts, is_tombstone)
        self.highest_seen = next_expected - 1
        self.last_nack = 0.0


class Chat:
    def __init__(self, my_id, router, membership):
        self.my_id = my_id
        self.router = router
        self.membership = membership
        self.session = membership.session
        self.stats = Counter()
        self._seq = 0
        self._history = OrderedDict()   # seq -> (text, ts)
        self._rx = {}                   # sender_id -> _RxState
        self._lock = threading.Lock()
        self._deliver_cbs = []
        self._deliver_q = queue.Queue()  # in-order messages waiting for the UI
        self._out_q = queue.Queue()      # packets waiting to be sent
        self._stop = threading.Event()
        self._threads = []

    # ---- public API --------------------------------------------------------
    def on_chat(self, cb):
        self._deliver_cbs.append(cb)

    def start(self):
        self.router.register(MsgType.CHAT, self._on_chat)
        self.router.register(MsgType.CHAT_NACK, self._on_nack)
        self.membership.add_heartbeat_provider(self._heartbeat_info)
        self.membership.on_heartbeat(self._on_heartbeat)
        for target, name in ((self._deliver_loop, "chat-deliver"),
                             (self._out_loop, "chat-out"),
                             (self._nack_loop, "chat-nack")):
            t = threading.Thread(target=target, daemon=True, name=name)
            t.start()
            self._threads.append(t)

    def stop(self):
        self._stop.set()
        self._deliver_q.put(None)
        self._out_q.put(None)

    def send(self, text):
        with self._lock:
            self._seq += 1
            seq = self._seq
            ts = time.time()
            self._history[seq] = (text, ts)
            while len(self._history) > config.CHAT_HISTORY_LIMIT:
                self._history.popitem(last=False)
        payload = {"session": self.session, "seq": seq, "text": text, "ts": ts}
        for addr in self.membership.get_peers().values():
            self._out_q.put((addr, MsgType.CHAT, payload))
        self.stats["sent"] += 1
        return seq

    # ---- heartbeat hooks (tail-loss detection) -----------------------------
    def _heartbeat_info(self):
        return {"chat_seq": self._seq}

    def _on_heartbeat(self, peer_id, payload):
        try:
            session, latest = int(payload["session"]), int(payload["chat_seq"])
        except (KeyError, TypeError, ValueError):
            return
        with self._lock:
            st = self._get_state(peer_id, session, latest)
            if st is None:
                return
            if latest > st.highest_seen:
                st.highest_seen = latest
            self._maybe_nack(peer_id, st, config.NACK_MIN_INTERVAL)

    # ---- receiving ---------------------------------------------------------
    def _get_state(self, sender, session, first_seq):
        """Find/create the receive state. Caller holds self._lock."""
        st = self._rx.get(sender)
        if st is not None and session < st.session:
            return None                 # packet from an older run of that peer
        if st is None or session > st.session:
            # First contact (or the peer restarted). Ask for at most the last
            # CHAT_REPLAY_LAST messages so a late joiner sees recent history.
            start = max(1, first_seq - config.CHAT_REPLAY_LAST + 1)
            st = _RxState(session, start)
            self._rx[sender] = st
        return st

    def _on_chat(self, addr, msg):
        p = msg.payload
        try:
            session, seq = int(p["session"]), int(p["seq"])
        except (KeyError, TypeError, ValueError):
            return
        gone = bool(p.get("gone"))
        with self._lock:
            st = self._get_state(msg.sender, session, seq)
            if st is None:
                return
            if seq > st.highest_seen:
                st.highest_seen = seq
            if seq < st.next_expected or seq in st.holdback:
                self.stats["duplicates_dropped"] += 1
            else:
                if len(st.holdback) < config.CHAT_HOLDBACK_LIMIT or seq == st.next_expected:
                    st.holdback[seq] = (p.get("text", ""), p.get("ts", 0), gone)
                    if seq != st.next_expected:
                        self.stats["held_back"] += 1
                # deliver everything that is now in order
                while st.next_expected in st.holdback:
                    text, ts, is_gap = st.holdback.pop(st.next_expected)
                    if not is_gap:
                        self._deliver_q.put((msg.sender, text, ts))
                        self.stats["delivered"] += 1
                    st.next_expected += 1
            self._maybe_nack(msg.sender, st, config.NACK_MIN_INTERVAL)

    # ---- NACK / retransmit -------------------------------------------------
    def _missing_ranges(self, st):
        """[[a,b], ...] of sequence numbers we are missing (capped in size)."""
        ranges, start, count = [], None, 0
        seq = st.next_expected
        while seq <= st.highest_seen and count < config.CHAT_MAX_NACK_SEQS:
            if seq in st.holdback:
                if start is not None:
                    ranges.append([start, seq - 1])
                    start = None
            else:
                if start is None:
                    start = seq
                count += 1
            seq += 1
        if start is not None:
            ranges.append([start, seq - 1])
        return ranges

    def _maybe_nack(self, sender, st, min_interval):
        """Ask `sender` for missing messages. Caller holds self._lock."""
        if st.highest_seen < st.next_expected:
            return
        now = time.monotonic()
        if now - st.last_nack < min_interval:
            return
        ranges = self._missing_ranges(st)
        if not ranges:
            return
        addr = self.membership.get_peers().get(sender)
        if addr is None:
            return
        st.last_nack = now
        self.stats["nacks_sent"] += 1
        self._out_q.put((addr, MsgType.CHAT_NACK,
                         {"session": st.session, "missing": ranges}))

    def _nack_loop(self):
        """Re-ask for gaps that are still open (the NACK itself may be lost)."""
        while not self._stop.wait(config.NACK_MIN_INTERVAL):
            with self._lock:
                for sender, st in self._rx.items():
                    self._maybe_nack(sender, st, config.NACK_RETRY_INTERVAL)

    def _on_nack(self, addr, msg):
        p = msg.payload
        if p.get("session") != self.session:
            return
        target = self.membership.get_peers().get(msg.sender, addr)
        budget = config.CHAT_MAX_NACK_SEQS
        for rng in p.get("missing", []):
            try:
                a, b = int(rng[0]), int(rng[1])
            except (TypeError, ValueError, IndexError):
                continue
            for seq in range(a, b + 1):
                if budget <= 0:
                    return
                with self._lock:
                    latest = self._seq
                    entry = self._history.get(seq)
                if seq > latest or seq < 1:
                    continue
                budget -= 1
                if entry is not None:
                    payload = {"session": self.session, "seq": seq,
                               "text": entry[0], "ts": entry[1]}
                    self.stats["retransmits"] += 1
                else:
                    # too old to resend: tell the receiver to skip it
                    payload = {"session": self.session, "seq": seq, "gone": True}
                self._out_q.put((target, MsgType.CHAT, payload))

    # ---- worker threads ----------------------------------------------------
    def _out_loop(self):
        while True:
            item = self._out_q.get()
            if item is None:
                return
            addr, msg_type, payload = item
            self.router.send(addr, msg_type, payload)

    def _deliver_loop(self):
        while True:
            item = self._deliver_q.get()
            if item is None:
                return
            for cb in list(self._deliver_cbs):
                try:
                    cb(*item)
                except Exception:
                    log.exception("on_chat callback failed")
