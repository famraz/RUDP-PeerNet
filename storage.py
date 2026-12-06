"""Step 1: File chunking, SHA-256 verification, replica placement, and local chunk store."""
import hashlib
import json
import os
from pathlib import Path
from typing import Dict, List, Tuple

import config as _cfg

DEFAULT_CHUNK_SIZE = getattr(_cfg, "DEFAULT_CHUNK_SIZE", 256 * 1024)  # 256 KB
DEFAULT_REPLICATION = getattr(_cfg, "DEFAULT_REPLICATION", 2)


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def sha256_file(file_path: str | Path, buf_size: int = 65536) -> str:
    h = hashlib.sha256()
    with open(file_path, "rb") as f:
        while True:
            block = f.read(buf_size)
            if not block:
                break
            h.update(block)
    return h.hexdigest()


def build_manifest(file_path: str | Path, chunk_size: int = DEFAULT_CHUNK_SIZE) -> dict:
    """Split a file into chunks in memory or stream hashes to create a shareable manifest."""
    path = Path(file_path)
    if not path.is_file():
        raise FileNotFoundError(f"Shared file not found: {path}")

    file_size = path.stat().st_size
    file_hash = sha256_file(path)
    file_id = file_hash[:16]
    chunk_hashes: List[str] = []

    with open(path, "rb") as f:
        while True:
            chunk = f.read(chunk_size)
            if not chunk:
                break
            chunk_hashes.append(sha256_bytes(chunk))

    return {
        "file_id": file_id,
        "filename": path.name,
        "size": file_size,
        "chunk_size": chunk_size,
        "num_chunks": len(chunk_hashes),
        "file_sha256": file_hash,
        "chunk_hashes": chunk_hashes,
    }


def read_chunk_from_file(file_path: str | Path, chunk_idx: int, chunk_size: int) -> bytes:
    with open(file_path, "rb") as f:
        f.seek(chunk_idx * chunk_size)
        return f.read(chunk_size)


def assign_replicas(
    file_id: str,
    num_chunks: int,
    peer_ids: List[int | str],
    replication: int = DEFAULT_REPLICATION,
) -> Dict[int, List[int | str]]:
    """
    Deterministically assign each chunk to `replication` distinct peers.
    Returns {chunk_idx: [holder_peer_id_1, holder_peer_id_2, ...]}.
    """
    unique_peers = sorted(set(peer_ids), key=lambda x: str(x))
    if not unique_peers or num_chunks <= 0:
        return {}

    k = min(max(1, replication), len(unique_peers))
    placements: Dict[int, List[int | str]] = {}

    for idx in range(num_chunks):
        # Rank peers deterministically using a hash of (file_id, idx, peer_id)
        ranked = sorted(
            unique_peers,
            key=lambda pid: hashlib.sha256(
                f"{file_id}:{idx}:{pid}".encode("utf-8")
            ).hexdigest(),
        )
        placements[idx] = ranked[:k]

    return placements


def reassemble_file(
    chunks_by_idx: Dict[int, bytes],
    manifest: dict,
    out_path: str | Path,
) -> Tuple[bool, str]:
    """
    Verify every chunk hash, write chunks 0..num_chunks-1 to `out_path`,
    and verify the full-file SHA-256 hash.
    Returns (is_valid, message).
    """
    num_chunks = manifest["num_chunks"]
    expected_chunk_hashes = manifest["chunk_hashes"]
    expected_file_hash = manifest["file_sha256"]

    if len(chunks_by_idx) != num_chunks:
        return False, f"Missing chunks: have {len(chunks_by_idx)}/{num_chunks}"

    out = Path(out_path)
    out.parent.mkdir(parents=True, exist_ok=True)

    with open(out, "wb") as f:
        for idx in range(num_chunks):
            if idx not in chunks_by_idx:
                return False, f"Missing chunk {idx}"
            data = chunks_by_idx[idx]
            actual_c_hash = sha256_bytes(data)
            if actual_c_hash != expected_chunk_hashes[idx]:
                return False, f"Chunk {idx} hash mismatch"
            f.write(data)

    actual_file_hash = sha256_file(out)
    if actual_file_hash != expected_file_hash:
        return False, (
            f"Final file hash mismatch! expected={expected_file_hash[:12]} "
            f"got={actual_file_hash[:12]}"
        )

    return True, f"Verified OK ({out}, sha256={actual_file_hash[:16]}...)"


class LocalChunkStore:
    """Persists chunks and manifests on disk for a single peer."""

    def __init__(self, base_dir: str | Path, peer_id: int | str):
        self.root = Path(base_dir) / f"peer_{peer_id}"
        self.chunks_dir = self.root / "chunks"
        self.manifests_dir = self.root / "manifests"
        self.chunks_dir.mkdir(parents=True, exist_ok=True)
        self.manifests_dir.mkdir(parents=True, exist_ok=True)

    def _chunk_path(self, file_id: str, chunk_idx: int) -> Path:
        return self.chunks_dir / f"{file_id}_{chunk_idx:06d}.bin"

    def _manifest_path(self, file_id: str) -> Path:
        return self.manifests_dir / f"{file_id}.json"

    def save_manifest(self, manifest: dict) -> None:
        with open(self._manifest_path(manifest["file_id"]), "w", encoding="utf-8") as f:
            json.dump(manifest, f, indent=2)

    def get_manifest(self, file_id: str) -> dict | None:
        p = self._manifest_path(file_id)
        if not p.is_file():
            return None
        with open(p, "r", encoding="utf-8") as f:
            return json.load(f)

    def has_chunk(self, file_id: str, chunk_idx: int) -> bool:
        return self._chunk_path(file_id, chunk_idx).is_file()

    def put_chunk(self, file_id: str, chunk_idx: int, data: bytes, expected_hash: str | None = None) -> bool:
        if expected_hash is not None and sha256_bytes(data) != expected_hash:
            return False
        with open(self._chunk_path(file_id, chunk_idx), "wb") as f:
            f.write(data)
        return True

    def get_chunk(self, file_id: str, chunk_idx: int) -> bytes | None:
        p = self._chunk_path(file_id, chunk_idx)
        if not p.is_file():
            return None
        with open(p, "rb") as f:
            return f.read()

    def delete_chunk(self, file_id: str, chunk_idx: int) -> None:
        p = self._chunk_path(file_id, chunk_idx)
        try:
            p.unlink()
        except FileNotFoundError:
            pass

    def list_chunks(self, file_id: str | None = None):
        """
        If `file_id` is given: return sorted list of chunk indices [int, ...] for that file.
        If `file_id` is None: return sorted list of (file_id, chunk_idx) tuples across all files.
        """
        if file_id is not None:
            prefix = f"{file_id}_"
            indices: List[int] = []
            for name in os.listdir(self.chunks_dir):
                if name.startswith(prefix) and name.endswith(".bin"):
                    mid = name[len(prefix):-4]
                    if mid.isdigit():
                        indices.append(int(mid))
            return sorted(indices)

        pairs: List[Tuple[str, int]] = []
        for name in os.listdir(self.chunks_dir):
            if name.endswith(".bin") and "_" in name:
                stem = name[:-4]
                fid, sep, idx_str = stem.rpartition("_")
                if sep and fid and idx_str.isdigit():
                    pairs.append((fid, int(idx_str)))
        return sorted(pairs)