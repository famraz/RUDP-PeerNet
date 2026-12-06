"""
MODULE 5 - Join sync (works together with Member C).

What happens when a NEW peer joins the group:
  1. It waits until discovery (Module 1) finds at least one other peer.
  2. It asks a peer for the CATALOG: which files exist, how they are chunked,
     the hash of every chunk, and which peer holds which chunk.
  3. It runs C's placement function assign() on the NEW member list (including
     itself) to learn which chunks it is now responsible for.
  4. It downloads those chunks from the peers that hold them, verifying each
     chunk's hash, stores them, and tells everyone "I now hold chunk X".
  5. (Optional) old holders that are no longer responsible may drop a chunk, but
     ONLY if at least R other live peers still hold it (drop_unassigned()).

Things JoinSync needs from C (duck-typed; see mock_c.py for the exact shape):
    catalog        .files() .entry(file) .holders(file, idx) .add_holder(...)
                   .remove_holder(...) .to_wire() .merge_wire(wire)
    store          .has(file, idx) .put(file, idx, data) .delete(...) .list_chunks()
    assign         assign(file, idx, peer_ids, R) -> [peer_ids]
    fetch_chunk    fetch_chunk(peer_id, addr, file, idx) -> bytes | None

If C's names differ, wrap them in a tiny adapter. JoinSync itself won't change.

New message type added by B: HAVE_CHUNK {"file", "idx", "have": true|false}
(add it to the protocol spec).
"""
import hashlib
import logging
import random
import threading
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

import config
from messages import MsgType

log = logging.getLogger("join_sync")


def _hash(data):
    # C's manifest uses SHA-256 hex. If C picks something else, change it here.
    return hashlib.sha256(data).hexdigest()


class JoinSync:
    def __init__(self, my_id, router, membership, catalog, store, assign, fetch_chunk,
                 replication=config.REPLICATION_FACTOR):
        self.my_id = my_id
        self.router = router
        self.membership = membership
        self.catalog = catalog
        self.store = store
        self.assign = assign
        self.fetch_chunk = fetch_chunk
        self.R = replication
        self.stats = Counter()
        self._lock = threading.Lock()
        self._progress = {}                 # sender -> {"total": n, "files": set()}
        self._cat_event = threading.Event()
        self._serve_pool = ThreadPoolExecutor(max_workers=2, thread_name_prefix="catalog-serve")
        router.register(MsgType.CATALOG_REQUEST, self._on_catalog_request)
        router.register(MsgType.CATALOG_REPLY, self._on_catalog_reply)
        router.register(MsgType.HAVE_CHUNK, self._on_have_chunk)

    # ---- the new-peer side -------------------------------------------------
    def run(self, wait_for_peer=10.0):
        """Sync this (new) peer with the group. Returns a summary dict."""
        result = {"catalog_from": None, "fetched": 0, "failed": []}
        if not self.membership.wait_for_peers(1, wait_for_peer):
            log.info("no other peers found: I am the first member, nothing to sync")
            return result
        # Discovery is gradual: wait until the member list stops changing, or
        # assign() would run on an incomplete list and give us too many chunks.
        self._wait_for_stable_peers()
        result["catalog_from"] = self._get_catalog()
        if result["catalog_from"] is None:
            log.warning("could not get a catalog from any peer")
            return result
        todo = self._my_missing_chunks()
        log.info("I am responsible for %d chunk(s) I do not have yet", len(todo))
        for round_no in range(2):           # second round retries leftovers
            if not todo:
                break
            with ThreadPoolExecutor(max_workers=config.FETCH_WORKERS,
                                    thread_name_prefix="join-fetch") as pool:
                oks = list(pool.map(lambda fi: self._fetch_one(*fi), todo))
            todo = [fi for fi, ok in zip(todo, oks) if not ok]
            if todo and round_no == 0:
                time.sleep(0.5)
        result["fetched"] = self.stats["chunks_fetched"]
        result["failed"] = todo
        return result

    def _wait_for_stable_peers(self, max_wait=8.0):
        settle = 2.5 * self.membership.interval
        last, since = set(self.membership.get_peers()), time.monotonic()
        deadline = since + max_wait
        while time.monotonic() < deadline:
            now = time.monotonic()
            cur = set(self.membership.get_peers())
            if cur != last:
                last, since = cur, now
            elif now - since >= settle:
                return
            time.sleep(0.05)

    def _get_catalog(self):
        for attempt in range(config.CATALOG_ATTEMPTS):
            peers = sorted(self.membership.get_peers().items())
            if not peers:
                time.sleep(0.5)
                continue
            pid, addr = peers[attempt % len(peers)]      # rotate through peers
            with self._lock:
                self._progress.clear()
            self._cat_event.clear()
            self.router.send(addr, MsgType.CATALOG_REQUEST, {})
            if self._cat_event.wait(config.CATALOG_TIMEOUT):
                return pid
            log.info("no catalog from peer %s, trying another", pid)
        return None

    def _my_missing_chunks(self):
        peer_ids = sorted(set(self.membership.get_peers()) | {self.my_id})
        todo = []
        for file in self.catalog.files():
            for idx in range(len(self.catalog.entry(file)["hashes"])):
                if (self.my_id in self.assign(file, idx, peer_ids, self.R)
                        and not self.store.has(file, idx)):
                    todo.append((file, idx))
        return todo

    def _fetch_one(self, file, idx):
        expected = self.catalog.entry(file)["hashes"][idx]
        alive = self.membership.get_peers()
        sources = [p for p in self.catalog.holders(file, idx) if p != self.my_id and p in alive]
        random.shuffle(sources)
        for pid in sources:
            addr = self.membership.get_peers().get(pid)
            if addr is None:
                continue                    # that peer just left
            data = self.fetch_chunk(pid, addr, file, idx)
            if data is None:
                self.stats["fetch_failed"] += 1
                continue
            if _hash(data) != expected:
                self.stats["hash_mismatch"] += 1
                log.warning("bad hash for %s[%d] from peer %s", file, idx, pid)
                continue
            self.store.put(file, idx, data)
            self.catalog.add_holder(file, idx, self.my_id)
            self.stats["chunks_fetched"] += 1
            self._announce(file, idx, True)
            return True
        log.warning("could not fetch %s[%d] from any source", file, idx)
        return False

    def _announce(self, file, idx, have):
        for addr in self.membership.get_peers().values():
            self.router.send(addr, MsgType.HAVE_CHUNK, {"file": file, "idx": idx, "have": have})

    # ---- the existing-peer side -------------------------------------------
    def _on_catalog_request(self, addr, msg):
        target = self.membership.get_peers().get(msg.sender, addr)
        self._serve_pool.submit(self._serve_catalog, target)

    def _serve_catalog(self, target):
        """One CATALOG_REPLY per file, so no single packet gets too big."""
        items = list(self.catalog.to_wire().items())
        if not items:
            self.router.send(target, MsgType.CATALOG_REPLY, {"total": 0})
        for i, (file, entry) in enumerate(items):
            self.router.send(target, MsgType.CATALOG_REPLY,
                             {"total": len(items), "index": i, "file": file, "entry": entry})

    def _on_catalog_reply(self, addr, msg):
        p = msg.payload
        try:
            total = int(p.get("total", 0))
        except (TypeError, ValueError):
            return
        if total > 0 and "file" in p and isinstance(p.get("entry"), dict):
            try:
                self.catalog.merge_wire({p["file"]: p["entry"]})
            except (KeyError, TypeError, ValueError):
                return
        with self._lock:
            prog = self._progress.setdefault(msg.sender, {"total": total, "files": set()})
            prog["total"] = total
            if total > 0:
                prog["files"].add(p.get("file"))
            complete = len(prog["files"]) >= total
        if complete:
            self._cat_event.set()

    def _on_have_chunk(self, addr, msg):
        file, idx = msg.payload.get("file"), msg.payload.get("idx")
        if not isinstance(idx, int):
            return
        if msg.payload.get("have", True):
            self.catalog.add_holder(file, idx, msg.sender)
        else:
            self.catalog.remove_holder(file, idx, msg.sender)

    # ---- optional: hand chunks over ---------------------------------------
    def drop_unassigned(self):
        """Delete chunks I am no longer responsible for, but ONLY when at least
        R other live peers hold them (so replication never falls below R)."""
        alive = self.membership.get_peers()
        peer_ids = sorted(set(alive) | {self.my_id})
        dropped = []
        for file, idx in self.store.list_chunks():
            if self.my_id in self.assign(file, idx, peer_ids, self.R):
                continue
            others = [p for p in self.catalog.holders(file, idx)
                      if p != self.my_id and p in alive]
            if len(others) >= self.R:
                self.store.delete(file, idx)
                self.catalog.remove_holder(file, idx, self.my_id)
                self._announce(file, idx, False)
                dropped.append((file, idx))
        return dropped
