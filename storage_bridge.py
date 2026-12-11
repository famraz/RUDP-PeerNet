"""
Bridge module connecting Member C's storage/transfer primitives (`storage.py`)
to Member B's `Router`, `Membership`, and `JoinSync` over Member A's `RUDPSocket`.
"""
from __future__ import annotations

import hashlib
import queue
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Optional, Tuple

import config as _cfg
from messages import MsgType
from storage import (
    LocalChunkStore,
    assign_replicas,
    build_manifest,
    read_chunk_from_file,
    reassemble_file,
    sha256_bytes,
)

DEFAULT_CHUNK_SIZE = getattr(_cfg, "DEFAULT_CHUNK_SIZE", 256 * 1024)
DEFAULT_REPLICATION = getattr(_cfg, "DEFAULT_REPLICATION", getattr(_cfg, "REPLICATION_FACTOR", 2))


def assign_chunk_holders(
    file_id: str,
    num_chunks: int,
    peer_ids: Iterable[int | str],
    replication: int = DEFAULT_REPLICATION,
) -> Dict[int, List[int | str]]:
    """Adapter matching JoinSync's `(file_id, num_chunks, peer_ids, replication)` signature."""
    return assign_replicas(file_id, num_chunks, list(peer_ids), replication=replication)


def assign_for_joinsync(file_id: str, chunk_idx: int, peer_ids: Iterable[int | str],
                        replication: int = DEFAULT_REPLICATION) -> List[int | str]:
    """Adapter for `JoinSync`: it calls `assign(file, idx, peer_ids, R)` and expects the
    LIST of holders for that one chunk (`assign_chunk_holders` returns a dict for all chunks,
    which made `my_id in result` always False, so a joining peer never took over chunks)."""
    return assign_replicas(file_id, int(chunk_idx) + 1, list(peer_ids), replication=replication)[int(chunk_idx)]


class SharedCatalog:
    """
    Thread-safe catalog compatible with both `JoinSync` and `demo_cli.py`.
    """

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._entries: Dict[str, Dict[str, Any]] = {}

    def register_manifest(
        self,
        manifest: Dict[str, Any],
        locations: Optional[Dict[int, List[Any]]] = None,
    ) -> str:
        file_id = str(manifest["file_id"])
        hashes = list(manifest.get("chunk_hashes") or manifest.get("hashes") or [])
        num_chunks = int(manifest.get("num_chunks", len(hashes)))
        chunk_size = int(manifest.get("chunk_size", DEFAULT_CHUNK_SIZE))
        file_size = int(manifest.get("size", manifest.get("file_size", 0)))

        with self._lock:
            entry = self._entries.setdefault(
                file_id,
                {
                    "manifest": dict(manifest),
                    "size": file_size,
                    "chunk_size": chunk_size,
                    "num_chunks": num_chunks,
                    "hashes": hashes,
                    "locations": {},
                },
            )
            entry["manifest"].update(manifest)
            entry["manifest"]["file_id"] = file_id
            if file_size:
                entry["size"] = file_size
            entry["chunk_size"] = chunk_size
            entry["num_chunks"] = num_chunks
            if hashes:
                entry["hashes"] = hashes
            if locations:
                for c_idx, holders in locations.items():
                    self._add_locations_locked(file_id, int(c_idx), holders)
        return file_id

    def _add_locations_locked(self, file_id: str, chunk_idx: int, holders: Iterable[Any]) -> None:
        entry = self._entries.get(file_id)
        if not entry:
            return
        locs: Dict[int, List[Any]] = entry.setdefault("locations", {})
        current = list(locs.get(chunk_idx, []))
        for h in holders:
            if h not in current:
                current.append(h)
        locs[chunk_idx] = current

    def add_location(self, file_id: str, chunk_idx: int, peer_id: Any) -> None:
        with self._lock:
            if file_id not in self._entries:
                self._entries[file_id] = {
                    "manifest": {"file_id": file_id},
                    "size": 0,
                    "chunk_size": DEFAULT_CHUNK_SIZE,
                    "num_chunks": 0,
                    "hashes": [],
                    "locations": {},
                }
            self._add_locations_locked(file_id, int(chunk_idx), [peer_id])

    def remove_location(self, file_id: str, chunk_idx: int, peer_id: Any) -> None:
        with self._lock:
            entry = self._entries.get(file_id)
            if not entry:
                return
            locs = entry.get("locations", {})
            if int(chunk_idx) in locs:
                locs[int(chunk_idx)] = [p for p in locs[int(chunk_idx)] if p != peer_id]

    def holders_for(self, file_id: str, chunk_idx: int) -> List[Any]:
        with self._lock:
            entry = self._entries.get(file_id)
            if not entry:
                return []
            return list(entry.get("locations", {}).get(int(chunk_idx), []))

    # JoinSync catalog methods
    def holders(self, file_id: str, chunk_idx: int) -> List[Any]:
        return self.holders_for(file_id, chunk_idx)

    def add_holder(self, file_id: str, chunk_idx: int, peer_id: Any) -> None:
        self.add_location(file_id, chunk_idx, peer_id)

    def remove_holder(self, file_id: str, chunk_idx: int, peer_id: Any) -> None:
        self.remove_location(file_id, chunk_idx, peer_id)

    def get_manifest(self, file_id: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            entry = self._entries.get(file_id)
            return dict(entry["manifest"]) if entry and "manifest" in entry else None

    def entry(self, file_id: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            entry = self._entries.get(file_id)
            if not entry:
                return None
            return {
                "manifest": dict(entry.get("manifest", {})),
                "size": entry.get("size", 0),
                "chunk_size": entry.get("chunk_size", DEFAULT_CHUNK_SIZE),
                "num_chunks": entry.get("num_chunks", 0),
                "hashes": list(entry.get("hashes", [])),
                "locations": {k: list(v) for k, v in entry.get("locations", {}).items()},
            }

    def files(self) -> List[str]:
        with self._lock:
            return list(self._entries.keys())

    def all_entries(self) -> Dict[str, Dict[str, Any]]:
        with self._lock:
            return {
                fid: snap
                for fid in self._entries
                if (snap := self.entry(fid)) is not None
            }

    def export_entries(self) -> Dict[str, Dict[str, Any]]:
        return self.all_entries()

    def import_entries(self, entries: Dict[str, Dict[str, Any]]) -> None:
        if not isinstance(entries, dict):
            return
        for fid, raw in entries.items():
            if not isinstance(raw, dict):
                continue
            manifest = dict(raw.get("manifest") or {})
            manifest.setdefault("file_id", fid)
            if raw.get("hashes") and not manifest.get("chunk_hashes"):
                manifest["chunk_hashes"] = list(raw["hashes"])
            if raw.get("size") is not None and "size" not in manifest:
                manifest["size"] = raw["size"]
            if raw.get("chunk_size") is not None and "chunk_size" not in manifest:
                manifest["chunk_size"] = raw["chunk_size"]
            if raw.get("num_chunks") is not None and "num_chunks" not in manifest:
                manifest["num_chunks"] = raw["num_chunks"]
            self.register_manifest(manifest, locations=raw.get("locations"))

    def to_wire(self) -> Dict[str, Dict[str, Any]]:
        with self._lock:
            out: Dict[str, Dict[str, Any]] = {}
            for fid, e in self._entries.items():
                locs = {str(i): list(v) for i, v in e.get("locations", {}).items()}
                out[fid] = {
                    "manifest": dict(e.get("manifest", {})),
                    "size": e.get("size", 0),
                    "chunk_size": e.get("chunk_size", DEFAULT_CHUNK_SIZE),
                    "num_chunks": e.get("num_chunks", 0),
                    "hashes": list(e.get("hashes", [])),
                    "locations": locs,
                }
            return out

    def merge_wire(self, wire: Dict[str, Dict[str, Any]]) -> None:
        if not isinstance(wire, dict):
            return
        for fid, raw in wire.items():
            if not isinstance(raw, dict):
                continue
            locs: Dict[int, List[Any]] = {}
            for idx_s, pids in (raw.get("locations") or {}).items():
                locs[int(idx_s)] = list(pids)
            manifest = dict(raw.get("manifest") or {})
            manifest.setdefault("file_id", fid)
            if raw.get("hashes") and not manifest.get("chunk_hashes"):
                manifest["chunk_hashes"] = list(raw["hashes"])
            if raw.get("size") is not None and "size" not in manifest:
                manifest["size"] = raw["size"]
            if raw.get("chunk_size") is not None and "chunk_size" not in manifest:
                manifest["chunk_size"] = raw["chunk_size"]
            if raw.get("num_chunks") is not None and "num_chunks" not in manifest:
                manifest["num_chunks"] = raw["num_chunks"]
            self.register_manifest(manifest, locations=locs)


class DiskChunkStoreAdapter(LocalChunkStore):
    """Extends `LocalChunkStore` with methods expected by `JoinSync` and `RouterStorageService`."""

    def has(self, file_id: str, chunk_idx: int) -> bool:
        return self.has_chunk(file_id, chunk_idx)

    def put(self, file_id: str, chunk_idx: int, data: bytes, expected_hash: Optional[str] = None) -> bool:
        return self.put_chunk(file_id, chunk_idx, data, expected_hash=expected_hash)

    def delete(self, file_id: str, chunk_idx: int) -> None:
        self.delete_chunk(file_id, chunk_idx)

    def chunks_for_file(self, file_id: str) -> List[int]:
        return super().list_chunks(file_id=file_id)

    def all_chunk_pairs(self) -> List[Tuple[str, int]]:
        return super().list_chunks(file_id=None)


class RUDPTransportAdapter:
    """
    Adapts `RUDPSocket` to `Router`'s `on_message(cb)`, `send(addr, data)`, and `close()` interface.
    """

    def __init__(self, sock: Any, default_stream: int = 0, recv_poll: float = 0.05) -> None:
        self.sock = sock
        self.default_stream = default_stream
        self.recv_poll = recv_poll
        self.local_addr = getattr(sock, "addr", None) or getattr(sock, "local_addr", None)
        self._closed = False
        self._on_message: Optional[Callable[[Tuple[str, int], bytes], None]] = None
        self._rx_thread: Optional[threading.Thread] = None

    def on_message(self, callback: Callable[[Tuple[str, int], bytes], None]) -> None:
        self._on_message = callback
        if self._rx_thread is None and not self._closed:
            self._rx_thread = threading.Thread(
                target=self._rx_loop,
                name="rudp-transport-rx",
                daemon=True,
            )
            self._rx_thread.start()

    def _rx_loop(self) -> None:
        while not self._closed:
            try:
                addr, _stream, data = self.sock.recv(timeout=self.recv_poll)
            except queue.Empty:
                continue
            except Exception:
                if self._closed:
                    break
                continue
            if self._on_message is not None and data is not None:
                self._on_message(addr, data)

    def send(self, addr: Tuple[str, int], data: bytes) -> None:
        if self._closed:
            return
        if isinstance(data, str):
            data = data.encode("utf-8")
        try:
            try:
                self.sock.send(addr, data, stream=self.default_stream)
            except TypeError:
                self.sock.send(addr, data)
        except ConnectionError:
            # Peer did not ACK within max_retx; let caller/reaper handle unreachable peer
            return

    def close(self) -> None:
        self._closed = True
        if self._rx_thread is not None and threading.current_thread() is not self._rx_thread:
            self._rx_thread.join(timeout=1.0)
        if hasattr(self.sock, "close"):
            self.sock.close()


class RouterStorageService:
    """
    Handles chunk push (`STORE_CHUNK`), chunk pull (`CHUNK_REQUEST` / `CHUNK_DATA` / `CHUNK_ERROR`),
    catalog sync (`CATALOG_REQUEST` / `CATALOG_REPLY`), file sharing, and parallel downloads
    using `Router` (over RUDP).
    """

    def __init__(
        self,
        peer_id: Any,
        router: Any,
        membership: Any,
        store: DiskChunkStoreAdapter,
        catalog: SharedCatalog,
        chunk_timeout: float = 6.0,
        max_retries: int = 3,
        serve_catalog: bool = True,
        store_ack_timeout: float = 10.0,
    ) -> None:
        self.peer_id = peer_id
        self.router = router
        self.membership = membership
        self.store = store
        self.catalog = catalog
        self.chunk_timeout = chunk_timeout
        self.max_retries = max_retries

        self._pending_lock = threading.Lock()
        self._pending_chunks: Dict[Tuple[str, int], Tuple[Optional[bytes], threading.Event]] = {}
        # (#5) share_file waits for STORE_OK from each holder instead of assuming delivery
        self._pending_store: Dict[Tuple[str, int, Any], threading.Event] = {}
        self.store_ack_timeout = store_ack_timeout
        # (#7) remember which peer really served each chunk (for accurate source reporting)
        self._served_by: Dict[Tuple[str, int], Any] = {}
        # (#4) JoinSync also answers CATALOG_REQUEST; set serve_catalog=False when JoinSync is used
        self._serve_catalog = serve_catalog

        self._register_handlers()
        if membership is not None and hasattr(membership, "on_join"):
            membership.on_join(self._send_catalog_to_peer)   # a peer that comes back after a drop learns the files

    def _send_catalog_to_peer(self, pid: Any) -> None:
        addr = self._peer_addr(pid)
        if addr is None:
            return
        items = list(self.catalog.export_entries().items())
        for i, (fid, entry) in enumerate(items):
            self.router.send(addr, MsgType.CATALOG_REPLY, {"total": len(items), "index": i, "file": fid, "entry": entry})

    def _announce(self, manifest: Dict[str, Any], locations: Dict[int, List[Any]], addrs: Iterable[Any]) -> None:
        self.catalog.register_manifest(manifest, locations=locations)
        hashes = manifest["chunk_hashes"]
        wire_entry = {
            "manifest": manifest,
            "size": manifest.get("size", manifest.get("file_size", 0)),
            "chunk_size": manifest.get("chunk_size", DEFAULT_CHUNK_SIZE),
            "num_chunks": manifest["num_chunks"],
            "hashes": list(hashes),
            "locations": {str(k): list(v) for k, v in locations.items()},
        }
        for a in addrs:
            self.router.send(a, MsgType.CATALOG_REPLY,
                             {"total": 1, "index": 0, "file": manifest["file_id"], "entry": wire_entry})

    def _register_handlers(self) -> None:
        self.router.register(MsgType.STORE_CHUNK, self._on_store_chunk)
        self.router.register(MsgType.CHUNK_REQUEST, self._on_chunk_req)
        self.router.register(MsgType.CHUNK_DATA, self._on_chunk_res)
        self.router.register(MsgType.CHUNK_ERROR, self._on_chunk_err)
        if self._serve_catalog:
            self.router.register(MsgType.CATALOG_REQUEST, self._on_catalog_request)
        self.router.register(MsgType.CATALOG_REPLY, self._on_catalog_reply)
        self.router.register(MsgType.STORE_OK, self._on_store_ok)

    def _peer_addr(self, peer_id: Any) -> Optional[Tuple[str, int]]:
        if peer_id == self.peer_id:
            return None
        peers = self.membership.get_peers() if self.membership else {}
        if peer_id in peers:
            return peers[peer_id]
        for pid, addr in peers.items():
            if str(pid) == str(peer_id):
                return addr
        return None

    def _on_store_chunk(self, _addr: Tuple[str, int], msg: Any) -> None:
        payload = msg.payload if isinstance(msg.payload, dict) else {}
        blob = bytes(getattr(msg, "blob", b"") or b"")
        file_id = payload.get("file_id") if payload.get("file_id") is not None else payload.get("file")
        chunk_idx = payload.get("chunk_idx") if payload.get("chunk_idx") is not None else payload.get("idx")
        expected_hash = payload.get("chunk_hash")
        manifest = payload.get("manifest")

        if blob:
            data = blob
        elif payload.get("data_hex") is not None:
            data = bytes.fromhex(payload["data_hex"])
        else:
            return

        if file_id is None or chunk_idx is None:
            return
        chunk_idx = int(chunk_idx)

        if manifest:
            self.catalog.register_manifest(manifest)
            self.store.save_manifest(manifest)

        if self.store.put_chunk(file_id, chunk_idx, data, expected_hash=expected_hash):
            self.catalog.add_location(file_id, chunk_idx, self.peer_id)
            if msg.sender is not None and msg.sender != self.peer_id:
                self.catalog.add_location(file_id, chunk_idx, msg.sender)
            reply_addr = self._peer_addr(msg.sender) or _addr
            if reply_addr is not None:
                self.router.send(
                    reply_addr,
                    MsgType.STORE_OK,
                    {"file_id": file_id, "chunk_idx": chunk_idx, "file": file_id, "idx": chunk_idx},
                )

    def _on_store_ok(self, _addr: Tuple[str, int], msg: Any) -> None:
        payload = msg.payload if isinstance(msg.payload, dict) else {}
        file_id = payload.get("file_id") if payload.get("file_id") is not None else payload.get("file")
        chunk_idx = payload.get("chunk_idx") if payload.get("chunk_idx") is not None else payload.get("idx")
        if file_id is None or chunk_idx is None:
            return
        with self._pending_lock:
            ev = self._pending_store.get((str(file_id), int(chunk_idx), msg.sender))
        if ev is not None:
            ev.set()

    def _on_chunk_req(self, addr: Tuple[str, int], msg: Any) -> None:
        payload = msg.payload if isinstance(msg.payload, dict) else {}
        file_id = payload.get("file_id") if payload.get("file_id") is not None else payload.get("file")
        chunk_idx = payload.get("chunk_idx") if payload.get("chunk_idx") is not None else payload.get("idx")
        if file_id is None or chunk_idx is None:
            return
        chunk_idx = int(chunk_idx)

        data = self.store.get_chunk(file_id, chunk_idx)
        if data is None:
            man = self.catalog.get_manifest(file_id) or self.store.get_manifest(file_id)
            src_path = man.get("source_path") if man else None
            if src_path and Path(src_path).is_file():
                c_size = int(man.get("chunk_size", DEFAULT_CHUNK_SIZE))
                data = read_chunk_from_file(src_path, chunk_idx, c_size)

        target_addr = self._peer_addr(msg.sender) or addr
        if target_addr is None:
            return

        if data is None:
            self.router.send(
                target_addr,
                MsgType.CHUNK_ERROR,
                {"file_id": file_id, "chunk_idx": chunk_idx, "file": file_id, "idx": chunk_idx, "error": "not_found"},
            )
            return

        reply = {
            "file_id": file_id,
            "chunk_idx": chunk_idx,
            "file": file_id,
            "idx": chunk_idx,
            "chunk_hash": sha256_bytes(data),
        }
        self.router.send(target_addr, MsgType.CHUNK_DATA, reply, blob=data)

    def _on_chunk_res(self, _addr: Tuple[str, int], msg: Any) -> None:
        payload = msg.payload if isinstance(msg.payload, dict) else {}
        blob = bytes(getattr(msg, "blob", b"") or b"")
        file_id = payload.get("file_id") if payload.get("file_id") is not None else payload.get("file")
        chunk_idx = payload.get("chunk_idx") if payload.get("chunk_idx") is not None else payload.get("idx")
        expected_hash = payload.get("chunk_hash")
        if file_id is None or chunk_idx is None:
            return

        if blob:
            data: Optional[bytes] = blob
        elif payload.get("data_hex") is not None:
            data = bytes.fromhex(payload["data_hex"])
        else:
            data = None

        if data is not None and expected_hash and sha256_bytes(data) != expected_hash:
            data = None

        key = (str(file_id), int(chunk_idx))
        with self._pending_lock:
            pending = self._pending_chunks.get(key)
            if pending is not None:
                _old, ev = pending
                self._pending_chunks[key] = (data, ev)
                ev.set()

    def _on_chunk_err(self, _addr: Tuple[str, int], msg: Any) -> None:
        payload = msg.payload if isinstance(msg.payload, dict) else {}
        file_id = payload.get("file_id") if payload.get("file_id") is not None else payload.get("file")
        chunk_idx = payload.get("chunk_idx") if payload.get("chunk_idx") is not None else payload.get("idx")
        if file_id is None or chunk_idx is None:
            return
        key = (str(file_id), int(chunk_idx))
        with self._pending_lock:
            pending = self._pending_chunks.get(key)
            if pending is not None:
                _old, ev = pending
                self._pending_chunks[key] = (None, ev)
                ev.set()

    def _on_catalog_request(self, addr: Tuple[str, int], msg: Any) -> None:
        target_addr = self._peer_addr(msg.sender) or addr
        if target_addr is None:
            return
        entries = self.catalog.export_entries()
        items = list(entries.items())
        total = len(items)
        for idx, (fid, entry) in enumerate(items):
            self.router.send(
                target_addr,
                MsgType.CATALOG_REPLY,
                {"total": total, "index": idx, "file": fid, "entry": entry},
            )

    def _on_catalog_reply(self, _addr: Tuple[str, int], msg: Any) -> None:
        payload = msg.payload if isinstance(msg.payload, dict) else {}
        entry = payload.get("entry")
        fid = payload.get("file")
        if isinstance(entry, dict):
            target_fid = fid or entry.get("manifest", {}).get("file_id", "")
            if target_fid:
                self.catalog.import_entries({target_fid: entry})
            man = entry.get("manifest")
            if isinstance(man, dict) and man.get("file_id"):
                self.store.save_manifest(man)

    def share_file(
        self,
        file_path: str | Path,
        replication: int = DEFAULT_REPLICATION,
        chunk_size: int = DEFAULT_CHUNK_SIZE,
    ) -> Dict[str, Any]:
        path = Path(file_path)
        manifest = build_manifest(path, chunk_size=chunk_size)
        manifest["source_path"] = str(path.resolve())
        file_id = manifest["file_id"]
        num_chunks = manifest["num_chunks"]
        hashes = manifest["chunk_hashes"]

        peers_now = dict(self.membership.get_peers()) if self.membership else {}
        all_peer_ids = [self.peer_id] + [pid for pid in peers_now.keys() if pid != self.peer_id]
        placements = assign_replicas(file_id, num_chunks, all_peer_ids, replication=replication)

        locations: Dict[int, List[Any]] = {}
        confirmed: Dict[int, List[Any]] = {}
        waiting: List[Tuple[int, Any, threading.Event]] = []
        for chunk_idx in range(num_chunks):
            chunk_bytes = read_chunk_from_file(path, chunk_idx, chunk_size)
            c_hash = hashes[chunk_idx]
            holders = list(placements.get(chunk_idx, [self.peer_id]))
            if self.peer_id not in holders:
                holders.insert(0, self.peer_id)

            confirmed[chunk_idx] = []
            for holder_id in holders:
                if holder_id == self.peer_id:
                    if self.store.put_chunk(file_id, chunk_idx, chunk_bytes, expected_hash=c_hash):
                        confirmed[chunk_idx].append(self.peer_id)
                    continue
                addr = peers_now.get(holder_id) or self._peer_addr(holder_id)
                if addr is None:
                    continue
                payload = {
                    "file_id": file_id,
                    "chunk_idx": chunk_idx,
                    "file": file_id,
                    "idx": chunk_idx,
                    "chunk_hash": c_hash,
                    "manifest": manifest,
                }
                ev = threading.Event()
                with self._pending_lock:
                    self._pending_store[(file_id, chunk_idx, holder_id)] = ev
                waiting.append((chunk_idx, holder_id, ev))
                self.router.send(addr, MsgType.STORE_CHUNK, payload, blob=chunk_bytes)

        # Announce the file NOW (the sharer holds every chunk) so peers see it in /files at once;
        # the confirmed holder list is announced again below.
        self.store.save_manifest(manifest)
        self._announce(manifest, {i: [self.peer_id] for i in range(num_chunks)}, peers_now.values())

        # Wait for STORE_OK - but never longer than store_ack_timeout, and not for a holder that has left.
        deadline = time.monotonic() + self.store_ack_timeout
        unconfirmed: List[Tuple[int, Any]] = []
        for chunk_idx, holder_id, ev in waiting:
            got = False
            while not got and time.monotonic() < deadline:
                got = ev.wait(timeout=0.25)
                alive = self.membership.get_peers() if self.membership else {}
                if not got and self.membership and holder_id not in alive:
                    break
            if got:
                confirmed[chunk_idx].append(holder_id)
            else:
                unconfirmed.append((chunk_idx, holder_id))
            with self._pending_lock:
                self._pending_store.pop((file_id, chunk_idx, holder_id), None)

        for chunk_idx in range(num_chunks):
            locations[chunk_idx] = confirmed[chunk_idx] or [self.peer_id]
        now_alive = dict(self.membership.get_peers()).values() if self.membership else peers_now.values()
        self._announce(manifest, locations, now_alive)

        return {"manifest": manifest, "placements": placements, "unconfirmed": unconfirmed}

    def fetch_chunk(
        self,
        file_id_or_peer: Any,
        chunk_idx_or_addr: Any,
        file_id_opt: Optional[str] = None,
        chunk_idx_opt: Optional[int] = None,
        candidate_peers: Optional[List[Any]] = None,
        expected_hash: Optional[str] = None,
    ) -> Optional[bytes]:
        if file_id_opt is not None and chunk_idx_opt is not None:
            peer_id = file_id_or_peer
            addr = chunk_idx_or_addr
            file_id = str(file_id_opt)
            chunk_idx = int(chunk_idx_opt)
            if expected_hash is None:
                entry = self.catalog.entry(file_id)
                if entry and chunk_idx < len(entry.get("hashes", [])):
                    expected_hash = entry["hashes"][chunk_idx]

            local = self.store.get_chunk(file_id, chunk_idx)
            if local is not None and (expected_hash is None or sha256_bytes(local) == expected_hash):
                return local

            if addr is not None and peer_id is not None:
                key = (file_id, chunk_idx)
                for _attempt in range(self.max_retries):
                    ev = threading.Event()
                    with self._pending_lock:
                        self._pending_chunks[key] = (None, ev)
                    try:
                        self.router.send(
                            addr,
                            MsgType.CHUNK_REQUEST,
                            {"file_id": file_id, "chunk_idx": chunk_idx, "file": file_id, "idx": chunk_idx},
                        )
                        if ev.wait(timeout=self.chunk_timeout):
                            with self._pending_lock:
                                data, _ = self._pending_chunks.get(key, (None, ev))
                            if data is not None and (expected_hash is None or sha256_bytes(data) == expected_hash):
                                self.store.put_chunk(file_id, chunk_idx, data, expected_hash=expected_hash)
                                self.catalog.add_location(file_id, chunk_idx, self.peer_id)
                                self.catalog.add_location(file_id, chunk_idx, peer_id)
                                self._served_by[(file_id, chunk_idx)] = peer_id
                                return data
                    finally:
                        with self._pending_lock:
                            self._pending_chunks.pop(key, None)
            return None

        file_id = str(file_id_or_peer)
        chunk_idx = int(chunk_idx_or_addr)
        candidates = candidate_peers

        if expected_hash is None:
            entry = self.catalog.entry(file_id)
            if entry and chunk_idx < len(entry.get("hashes", [])):
                expected_hash = entry["hashes"][chunk_idx]

        local = self.store.get_chunk(file_id, chunk_idx)
        if local is not None:
            if expected_hash is None or sha256_bytes(local) == expected_hash:
                self.catalog.add_location(file_id, chunk_idx, self.peer_id)
                return local

        holders = (
            list(candidates)
            if candidates is not None
            else self.catalog.holders_for(file_id, chunk_idx)
        )
        peers_now = self.membership.get_peers() if self.membership else {}

        ordered_holders: List[Tuple[Any, Tuple[str, int]]] = []
        for h in holders:
            if h == self.peer_id:
                continue
            addr = peers_now.get(h) or self._peer_addr(h)
            if addr is not None:
                ordered_holders.append((h, addr))

        for pid, addr in peers_now.items():
            if pid != self.peer_id and all(existing_pid != pid for existing_pid, _ in ordered_holders):
                ordered_holders.append((pid, addr))

        if not ordered_holders:
            return None

        key = (file_id, chunk_idx)
        for attempt in range(self.max_retries):
            holder_id, addr = ordered_holders[attempt % len(ordered_holders)]
            ev = threading.Event()
            with self._pending_lock:
                self._pending_chunks[key] = (None, ev)

            try:
                self.router.send(
                    addr,
                    MsgType.CHUNK_REQUEST,
                    {"file_id": file_id, "chunk_idx": chunk_idx, "file": file_id, "idx": chunk_idx},
                )
                if ev.wait(timeout=self.chunk_timeout):
                    with self._pending_lock:
                        data, _ = self._pending_chunks.get(key, (None, ev))
                    if data is not None and (expected_hash is None or sha256_bytes(data) == expected_hash):
                        self.store.put_chunk(file_id, chunk_idx, data, expected_hash=expected_hash)
                        self.catalog.add_location(file_id, chunk_idx, self.peer_id)
                        self.catalog.add_location(file_id, chunk_idx, holder_id)
                        self._served_by[(file_id, chunk_idx)] = holder_id
                        return data
            finally:
                with self._pending_lock:
                    self._pending_chunks.pop(key, None)

        return None

    def download_file_parallel(
        self,
        file_id: str,
        out_path: str | Path,
        max_workers: int = 4,
        on_chunk_done: Optional[Callable[[int, Any, int, int], None]] = None,
    ) -> Tuple[bool, str, Dict[int, Any]]:
        entry = self.catalog.entry(file_id)
        manifest = self.catalog.get_manifest(file_id) or self.store.get_manifest(file_id)
        if not manifest and entry:
            manifest = entry.get("manifest")
        if not manifest:
            return False, f"No manifest found for {file_id}", {}

        num_chunks = int(manifest.get("num_chunks", len(manifest.get("chunk_hashes", []))))
        hashes = manifest.get("chunk_hashes") or (entry.get("hashes") if entry else []) or []

        chunks_by_idx: Dict[int, bytes] = {}
        sources: Dict[int, Any] = {}
        missing: List[int] = []

        for idx in range(num_chunks):
            exp_h = hashes[idx] if idx < len(hashes) else None
            local = self.store.get_chunk(file_id, idx)
            if local is not None and (exp_h is None or sha256_bytes(local) == exp_h):
                chunks_by_idx[idx] = local
                sources[idx] = self.peer_id
            else:
                missing.append(idx)

        total = num_chunks
        done_count = len(chunks_by_idx)
        lock = threading.Lock()

        def _worker(c_idx: int) -> Tuple[int, Optional[bytes], Any]:
            exp_h = hashes[c_idx] if c_idx < len(hashes) else None
            holders = self.catalog.holders_for(file_id, c_idx)
            if holders:
                holders = sorted(
                    holders,
                    key=lambda pid: hashlib.sha256(f"{file_id}:{c_idx}:{pid}".encode("utf-8")).hexdigest(),
                )
            data = self.fetch_chunk(file_id, c_idx, candidate_peers=holders, expected_hash=exp_h)
            chosen_src = self._served_by.pop((file_id, c_idx), holders[0] if holders else "peer")
            return c_idx, data, chosen_src

        if missing:
            with ThreadPoolExecutor(max_workers=max(1, min(max_workers, len(missing)))) as pool:
                futures = [pool.submit(_worker, idx) for idx in missing]
                for fut in as_completed(futures):
                    c_idx, data, src = fut.result()
                    if data is not None:
                        with lock:
                            chunks_by_idx[c_idx] = data
                            sources[c_idx] = src
                            done_count += 1
                            cur_done = done_count
                        if on_chunk_done:
                            on_chunk_done(c_idx, src, cur_done, total)

        ok, msg = reassemble_file(chunks_by_idx, manifest, out_path)
        return ok, msg, sources