"""Step 2: Chunk serving and multi-source parallel file download over RUDPSocket."""
from concurrent.futures import ThreadPoolExecutor, as_completed
import json
import queue
import struct
import threading
from typing import Callable, Dict, List, Optional, Set, Tuple

from storage import LocalChunkStore, reassemble_file, sha256_bytes

FILE_STREAM_BASE = 10  # Stream 0 = control, Stream 1 = chat, Stream >= 10 = chunk streams


def encode_frame(meta: dict, raw_bytes: bytes = b"") -> bytes:
    header_bytes = json.dumps(meta, separators=(",", ":")).encode("utf-8")
    return struct.pack("!I", len(header_bytes)) + header_bytes + raw_bytes


def decode_frame(msg: bytes) -> Tuple[dict, bytes]:
    if len(msg) < 4:
        raise ValueError("Frame too short")
    (hdr_len,) = struct.unpack_from("!I", msg, 0)
    start = 4
    end = start + hdr_len
    if len(msg) < end:
        raise ValueError("Truncated JSON header in frame")
    meta = json.loads(msg[start:end].decode("utf-8"))
    return meta, msg[end:]


class StorageNode:
    """
    Handles incoming chunk requests/stores and performs multi-source parallel downloads.
    """

    def __init__(
        self,
        rudp_sock,
        peer_id: int | str,
        store: LocalChunkStore,
        peer_addr_lookup: Callable[[int | str], Optional[Tuple[str, int]]],
        stream_id: int = FILE_STREAM_BASE,
    ):
        self.sock = rudp_sock
        self.peer_id = peer_id
        self.store = store
        self.get_peer_addr = peer_addr_lookup
        self.stream_id = stream_id

        self._pending_lock = threading.Lock()
        self._pending_events: Dict[Tuple[str, int], threading.Event] = {}
        self._pending_results: Dict[Tuple[str, int], Tuple[Optional[bytes], Optional[str]]] = {}

        self._rx_thread: Optional[threading.Thread] = None
        self._running = False

    def _chunk_stream(self, chunk_idx: int) -> int:
        return self.stream_id + (int(chunk_idx) % 500)

    def start_standalone_rx(self) -> None:
        if self._running:
            return
        self._running = True
        self._rx_thread = threading.Thread(target=self._standalone_loop, daemon=True)
        self._rx_thread.start()

    def stop_standalone_rx(self) -> None:
        self._running = False
        if self._rx_thread and self._rx_thread.is_alive():
            self._rx_thread.join(timeout=1.5)

    def _standalone_loop(self) -> None:
        while self._running:
            try:
                addr, stream, msg = self.sock.recv(timeout=0.2)
            except queue.Empty:
                continue
            except OSError:
                break
            self.handle_incoming(addr, stream, msg)

    def handle_incoming(self, addr: Tuple[str, int], stream: int, msg: bytes) -> bool:
        try:
            meta, payload = decode_frame(msg)
        except Exception:
            return False

        msg_type = meta.get("type")
        if msg_type == "CHUNK_REQUEST":
            threading.Thread(
                target=self._serve_chunk,
                args=(addr, stream, meta),
                daemon=True,
            ).start()
            return True

        if msg_type == "CHUNK_DATA":
            key = (meta["file_id"], int(meta["chunk_idx"]))
            err = meta.get("error")
            with self._pending_lock:
                self._pending_results[key] = (None if err else payload, err)
                ev = self._pending_events.get(key)
                if ev:
                    ev.set()
            return True

        if msg_type == "STORE_CHUNK":
            file_id = meta["file_id"]
            chunk_idx = int(meta["chunk_idx"])
            expected_hash = meta.get("sha256")
            ok = self.store.put_chunk(file_id, chunk_idx, payload, expected_hash=expected_hash)
            resp = encode_frame({
                "type": "STORE_OK" if ok else "CHUNK_ERROR",
                "file_id": file_id,
                "chunk_idx": chunk_idx,
                "error": None if ok else "hash_mismatch",
            })
            try:
                self.sock.send(addr, resp, stream=stream, timeout=20.0)
            except Exception:
                pass
            return True

        return False

    def _serve_chunk(self, requester_addr: Tuple[str, int], stream: int, meta: dict) -> None:
        file_id = meta["file_id"]
        chunk_idx = int(meta["chunk_idx"])
        data = self.store.get_chunk(file_id, chunk_idx)

        if data is None:
            reply = encode_frame({
                "type": "CHUNK_DATA",
                "file_id": file_id,
                "chunk_idx": chunk_idx,
                "error": "not_found",
            })
        else:
            reply = encode_frame({
                "type": "CHUNK_DATA",
                "file_id": file_id,
                "chunk_idx": chunk_idx,
                "sha256": sha256_bytes(data),
                "error": None,
            }, raw_bytes=data)

        try:
            self.sock.send(requester_addr, reply, stream=stream, timeout=30.0)
        except Exception:
            pass

    def _fetch_chunk_from_peer(
        self,
        file_id: str,
        chunk_idx: int,
        expected_hash: str,
        holder_id: int | str,
        send_timeout: float = 25.0,
        resp_timeout: float = 15.0,
    ) -> Tuple[bool, Optional[bytes], str, bool]:
        """
        Returns (ok, data, reason, peer_unreachable).
        """
        addr = self.get_peer_addr(holder_id)
        if addr is None:
            return False, None, f"unknown address for peer {holder_id}", True

        stream = self._chunk_stream(chunk_idx)
        key = (file_id, chunk_idx)
        ev = threading.Event()
        with self._pending_lock:
            self._pending_events[key] = ev
            self._pending_results.pop(key, None)

        req_bytes = encode_frame({
            "type": "CHUNK_REQUEST",
            "file_id": file_id,
            "chunk_idx": chunk_idx,
            "requester_id": self.peer_id,
        })

        try:
            self.sock.send(addr, req_bytes, stream=stream, timeout=send_timeout)
        except ConnectionError as exc:
            with self._pending_lock:
                self._pending_events.pop(key, None)
            return False, None, f"peer {holder_id} unreachable: {exc}", True
        except Exception as exc:
            with self._pending_lock:
                self._pending_events.pop(key, None)
            return False, None, f"send to peer {holder_id} failed: {exc}", False

        if not ev.wait(timeout=resp_timeout):
            with self._pending_lock:
                self._pending_events.pop(key, None)
            return False, None, f"timeout waiting for chunk {chunk_idx} from peer {holder_id}", False

        with self._pending_lock:
            self._pending_events.pop(key, None)
            data, err = self._pending_results.pop(key, (None, "missing_result"))

        if err:
            return False, None, f"peer {holder_id} error: {err}", False
        if data is None or sha256_bytes(data) != expected_hash:
            return False, None, f"chunk {chunk_idx} from peer {holder_id} failed hash check", False

        return True, data, "ok", False

    def download_file_parallel(
        self,
        manifest: dict,
        chunk_locations: Dict[int, List[int | str]],
        out_path: str,
        max_workers: int = 4,
        max_attempts_per_chunk: int = 6,
        on_chunk_done: Optional[Callable[[int, int | str, int, int], None]] = None,
    ) -> Tuple[bool, str, Dict[int, int | str]]:
        file_id = manifest["file_id"]
        num_chunks = manifest["num_chunks"]
        chunk_hashes = manifest["chunk_hashes"]

        self.store.save_manifest(manifest)

        downloaded: Dict[int, bytes] = {}
        source_used: Dict[int, int | str] = {}
        attempts: Dict[int, int] = {idx: 0 for idx in range(num_chunks)}
        rr_ptr: Dict[int, int] = {idx: 0 for idx in range(num_chunks)}
        dead_holders: Set[int | str] = set()
        in_flight = set()
        lock = threading.Lock()

        def schedule_one_attempt(chunk_idx: int):
            with lock:
                raw_holders = [h for h in chunk_locations.get(chunk_idx, []) if h != self.peer_id]
                if not raw_holders:
                    raw_holders = list(chunk_locations.get(chunk_idx, []))
                if not raw_holders:
                    return chunk_idx, None, None, "no replica holders"

                # Prefer live holders first; fall back to suspected dead ones only if none are live
                live_holders = [h for h in raw_holders if h not in dead_holders]
                candidates = live_holders if live_holders else list(raw_holders)

                start_pos = rr_ptr[chunk_idx] % len(candidates)
                ordered_holders = candidates[start_pos:] + candidates[:start_pos]
                rr_ptr[chunk_idx] += 1
                attempts[chunk_idx] += 1
                attempt_num = attempts[chunk_idx]

            last_reason = "no holders"
            for holder_id in ordered_holders:
                ok, data, reason, unreachable = self._fetch_chunk_from_peer(
                    file_id=file_id,
                    chunk_idx=chunk_idx,
                    expected_hash=chunk_hashes[chunk_idx],
                    holder_id=holder_id,
                )
                if unreachable:
                    with lock:
                        dead_holders.add(holder_id)
                if ok and data is not None:
                    return chunk_idx, holder_id, data, "ok"
                last_reason = reason

            return chunk_idx, None, None, f"attempt {attempt_num} failed: {last_reason}"

        with ThreadPoolExecutor(max_workers=max_workers) as pool:
            active_futures = {}

            def enqueue_ready():
                with lock:
                    for idx in range(num_chunks):
                        if idx in downloaded or idx in in_flight:
                            continue
                        if attempts[idx] >= max_attempts_per_chunk:
                            continue
                        in_flight.add(idx)
                        fut = pool.submit(schedule_one_attempt, idx)
                        active_futures[fut] = idx

            enqueue_ready()
            while active_futures:
                batch = list(active_futures.keys())
                for fut in as_completed(batch):
                    idx = active_futures.pop(fut)
                    with lock:
                        in_flight.discard(idx)
                    chunk_idx, holder_id, data, info = fut.result()
                    if data is not None and holder_id is not None:
                        self.store.put_chunk(file_id, chunk_idx, data, expected_hash=chunk_hashes[chunk_idx])
                        with lock:
                            downloaded[chunk_idx] = data
                            source_used[chunk_idx] = holder_id
                            done_count = len(downloaded)
                        if on_chunk_done:
                            on_chunk_done(chunk_idx, holder_id, done_count, num_chunks)
                    else:
                        with lock:
                            if attempts[chunk_idx] >= max_attempts_per_chunk and chunk_idx not in downloaded:
                                pool.shutdown(wait=False, cancel_futures=True)
                                return False, f"Failed chunk {chunk_idx} ({info})", source_used
                    enqueue_ready()

        if len(downloaded) != num_chunks:
            return False, f"Incomplete download: {len(downloaded)}/{num_chunks} chunks", source_used

        ok, msg = reassemble_file(downloaded, manifest, out_path)
        return ok, msg, source_used