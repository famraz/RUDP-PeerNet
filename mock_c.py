"""
MOCK of Member C's pieces (integration points #2 and #4).

Everything here is a STAND-IN so Module 5 can be built and tested before C's
code exists. When C is ready, replace these with C's real versions (or write a
10-line adapter) - JoinSync only relies on the methods listed below.

  assign(file_id, idx, peer_ids, R) -> [peer_ids]        (HRW / rendezvous hashing)
  Catalog      .add_file .files .entry .holders .add_holder .remove_holder
               .to_wire .merge_wire
  ChunkStore   .has .get .put .delete .list_chunks
  ChunkServer  answers CHUNK_REQUEST      (C's job)
  ChunkClient  .fetch(peer_id, addr, file, idx) -> bytes | None   (C's job)
"""
import hashlib
import threading

import config
from messages import MsgType


def sha256_hex(data):
    return hashlib.sha256(data).hexdigest()


def split_chunks(data, chunk_size):
    return [data[i:i + chunk_size] for i in range(0, len(data), chunk_size)]


def assign(file_id, idx, peer_ids, R=config.REPLICATION_FACTOR):
    """Highest-Random-Weight: every peer computes the same ranking, so all
    peers agree on the holders with no communication."""
    ranked = sorted(peer_ids,
                    key=lambda p: hashlib.sha256(("%s:%d:%d" % (file_id, idx, p)).encode()).hexdigest(),
                    reverse=True)
    return ranked[:R]


class Catalog:
    """{file: {size, chunk_size, hashes[], locations{idx: {peer_ids}}}}"""

    def __init__(self):
        self._files = {}
        self._lock = threading.Lock()

    def add_file(self, file, size, chunk_size, hashes):
        with self._lock:
            self._files.setdefault(file, {"size": size, "chunk_size": chunk_size,
                                          "hashes": list(hashes), "locations": {}})

    def files(self):
        with self._lock:
            return list(self._files)

    def entry(self, file):
        with self._lock:
            e = self._files[file]
            return {"size": e["size"], "chunk_size": e["chunk_size"],
                    "hashes": list(e["hashes"])}

    def holders(self, file, idx):
        with self._lock:
            e = self._files.get(file)
            return sorted(e["locations"].get(idx, ())) if e else []

    def add_holder(self, file, idx, peer_id):
        with self._lock:
            if file in self._files:
                self._files[file]["locations"].setdefault(idx, set()).add(peer_id)

    def remove_holder(self, file, idx, peer_id):
        with self._lock:
            e = self._files.get(file)
            if e:
                e["locations"].get(idx, set()).discard(peer_id)

    def to_wire(self):
        """JSON-friendly dict (JSON turns int keys into strings, so do it here)."""
        with self._lock:
            return {f: {"size": e["size"], "chunk_size": e["chunk_size"],
                        "hashes": list(e["hashes"]),
                        "locations": {str(i): sorted(s) for i, s in e["locations"].items()}}
                    for f, e in self._files.items()}

    def merge_wire(self, wire):
        for file, e in wire.items():
            self.add_file(file, e["size"], e["chunk_size"], e["hashes"])
            for idx_s, ids in e.get("locations", {}).items():
                for pid in ids:
                    self.add_holder(file, int(idx_s), int(pid))


class ChunkStore:
    """In-memory chunk storage (C's real one writes to disk)."""

    def __init__(self):
        self._data = {}
        self._lock = threading.Lock()

    def has(self, file, idx):
        with self._lock:
            return (file, idx) in self._data

    def get(self, file, idx):
        with self._lock:
            return self._data.get((file, idx))

    def put(self, file, idx, data):
        with self._lock:
            self._data[(file, idx)] = bytes(data)

    def delete(self, file, idx):
        with self._lock:
            self._data.pop((file, idx), None)

    def list_chunks(self):
        with self._lock:
            return list(self._data)


class ChunkServer:
    """Answers CHUNK_REQUEST with CHUNK_DATA (or CHUNK_ERROR)."""

    def __init__(self, router, store):
        self.router, self.store = router, store
        router.register(MsgType.CHUNK_REQUEST, self._on_request)

    def _on_request(self, addr, msg):
        file, idx = msg.payload.get("file"), msg.payload.get("idx")
        data = self.store.get(file, idx) if isinstance(idx, int) else None
        if data is None:
            self.router.send(addr, MsgType.CHUNK_ERROR,
                             {"file": file, "idx": idx, "error": "not_found"})
        else:
            self.router.send(addr, MsgType.CHUNK_DATA, {"file": file, "idx": idx}, blob=data)


class ChunkClient:
    """fetch() asks one peer for one chunk and waits for the answer."""

    def __init__(self, router):
        self.router = router
        self._pending = {}
        self._lock = threading.Lock()
        router.register(MsgType.CHUNK_DATA, self._on_data)
        router.register(MsgType.CHUNK_ERROR, self._on_error)

    def fetch(self, peer_id, addr, file, idx,
              timeout=config.CHUNK_FETCH_TIMEOUT, attempts=config.CHUNK_FETCH_ATTEMPTS):
        slot = {"event": threading.Event(), "data": None}
        key = (peer_id, file, idx)
        with self._lock:
            self._pending[key] = slot
        try:
            for _ in range(attempts):
                self.router.send(addr, MsgType.CHUNK_REQUEST, {"file": file, "idx": idx})
                if slot["event"].wait(timeout):
                    return slot["data"]
            return None
        finally:
            with self._lock:
                self._pending.pop(key, None)

    def _resolve(self, msg, data):
        key = (msg.sender, msg.payload.get("file"), msg.payload.get("idx"))
        with self._lock:
            slot = self._pending.get(key)
        if slot:
            slot["data"] = data
            slot["event"].set()

    def _on_data(self, addr, msg):
        self._resolve(msg, msg.blob)

    def _on_error(self, addr, msg):
        self._resolve(msg, None)


def seed_file(file_id, data, chunk_size, peers, R=config.REPLICATION_FACTOR):
    """Test helper: place a file's chunks the way C's Module 4 would.
    peers = {peer_id: {"store": ChunkStore, "catalog": Catalog}}"""
    chunks = split_chunks(data, chunk_size)
    hashes = [sha256_hex(c) for c in chunks]
    for p in peers.values():
        p["catalog"].add_file(file_id, len(data), chunk_size, hashes)
    for idx, chunk in enumerate(chunks):
        for holder in assign(file_id, idx, list(peers), R):
            peers[holder]["store"].put(file_id, idx, chunk)
            for p in peers.values():
                p["catalog"].add_holder(file_id, idx, holder)
    return hashes
