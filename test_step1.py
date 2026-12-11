"""Standalone test for Step 1: chunking, replication invariants, reassembly & hash check."""
import os
import shutil
import tempfile
from pathlib import Path

from storage import (
    DEFAULT_CHUNK_SIZE,
    assign_replicas,
    build_manifest,
    read_chunk_from_file,
    reassemble_file,
    LocalChunkStore,
)


def main():
    tmp = Path(tempfile.mkdtemp(prefix="p2p_step1_"))
    try:
        # 1. Create a 2.5 MB file (> 2 MB project requirement)
        src_file = tmp / "sample_2_5mb.bin"
        src_file.write_bytes(os.urandom(int(2.5 * 1024 * 1024)))

        manifest = build_manifest(src_file, chunk_size=DEFAULT_CHUNK_SIZE)
        print("Manifest:", {k: v for k, v in manifest.items() if k != "chunk_hashes"})
        assert manifest["num_chunks"] == 10  # 2.5 MB / 256 KB = 10 chunks

        # 2. Check replica placement with 4 peers, R = 2
        peers = [101, 102, 103, 104]
        placements = assign_replicas(manifest["file_id"], manifest["num_chunks"], peers, replication=2)
        placements_again = assign_replicas(manifest["file_id"], manifest["num_chunks"], peers, replication=2)

        assert placements == placements_again, "Placement must be deterministic across runs"

        held_by_peer = {p: set() for p in peers}
        for idx, holders in placements.items():
            assert len(holders) >= 2, f"Chunk {idx} has fewer than 2 replicas"
            assert len(set(holders)) == len(holders), f"Duplicate holder on chunk {idx}"
            for p in holders:
                held_by_peer[p].add(idx)

        for p, chunk_set in held_by_peer.items():
            print(f"Peer {p} holds chunks: {sorted(chunk_set)} (count={len(chunk_set)})")
            assert len(chunk_set) < manifest["num_chunks"], f"Peer {p} holds the entire file!"

        # 3. Populate local chunk stores according to placement and reassemble
        stores = {p: LocalChunkStore(tmp / "store", p) for p in peers}
        for idx, holders in placements.items():
            raw_chunk = read_chunk_from_file(src_file, idx, manifest["chunk_size"])
            for p in holders:
                ok = stores[p].put_chunk(manifest["file_id"], idx, raw_chunk, manifest["chunk_hashes"][idx])
                assert ok, f"Failed storing valid chunk {idx} on peer {p}"

        # Gather chunks from replica holders and reassemble
        collected = {}
        for idx in range(manifest["num_chunks"]):
            for holder_id in placements[idx]:
                data = stores[holder_id].get_chunk(manifest["file_id"], idx)
                if data is not None:
                    collected[idx] = data
                    break

        out_file = tmp / "reassembled.bin"
        ok, msg = reassemble_file(collected, manifest, out_file)
        print("Reassembly:", msg)
        assert ok

        # 4. Negative test: tampered chunk should fail hash check
        bad_collected = dict(collected)
        tampered = bytearray(bad_collected[0])
        tampered[0] ^= 0xFF
        bad_collected[0] = bytes(tampered)
        ok_bad, msg_bad = reassemble_file(bad_collected, manifest, tmp / "bad.bin")
        print("Tampered check:", msg_bad)
        assert not ok_bad

        print("\nSTEP 1 PASSED!")
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    main()