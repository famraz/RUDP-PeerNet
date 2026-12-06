"""Standalone test for Step 2: multi-source parallel download + hash verification."""
import os
import shutil
import tempfile
import time
from pathlib import Path

from rudp import LossyLink, RUDPSocket
from storage import (
    DEFAULT_CHUNK_SIZE,
    LocalChunkStore,
    assign_replicas,
    build_manifest,
    read_chunk_from_file,
)
from transfer import StorageNode


def run_case(label: str, loss: float, reorder: float, max_workers: int):
    print(f"\n=== Case: {label} (loss={loss}, reorder={reorder}, workers={max_workers}) ===", flush=True)
    tmp = Path(tempfile.mkdtemp(prefix="p2p_step2_"))
    nodes = []
    socks = []
    try:
        src_file = tmp / "shared_2_5mb.bin"
        src_file.write_bytes(os.urandom(int(2.5 * 1024 * 1024)))
        manifest = build_manifest(src_file, chunk_size=DEFAULT_CHUNK_SIZE)

        peer_ids = [1, 2, 3, 4]
        placements = assign_replicas(manifest["file_id"], manifest["num_chunks"], peer_ids, replication=2)

        addr_map = {}
        stores = {}
        for pid in peer_ids:
            sock = RUDPSocket(port=0, host="127.0.0.1", peer_id=pid, link=LossyLink(loss=loss, reorder=reorder))
            socks.append(sock)
            addr_map[pid] = sock.addr
            stores[pid] = LocalChunkStore(tmp / "stores", pid)

        for idx, holders in placements.items():
            raw = read_chunk_from_file(src_file, idx, manifest["chunk_size"])
            for h in holders:
                stores[h].put_chunk(manifest["file_id"], idx, raw, manifest["chunk_hashes"][idx])

        for pid in peer_ids:
            node = StorageNode(
                rudp_sock=socks[pid - 1],
                peer_id=pid,
                store=stores[pid],
                peer_addr_lookup=lambda target_id, m=addr_map: m.get(target_id),
            )
            node.start_standalone_rx()
            nodes.append(node)

        t0 = time.time()
        out_file = tmp / "peer4_downloaded.bin"

        def progress(c_idx, src_pid, done, total):
            print(f"  Chunk {c_idx} from Peer {src_pid} ({done}/{total})", flush=True)

        ok, msg, sources = nodes[3].download_file_parallel(
            manifest=manifest,
            chunk_locations=placements,
            out_path=str(out_file),
            max_workers=max_workers,
            on_chunk_done=progress,
        )
        dt = time.time() - t0
        print(f"Done in {dt:.2f}s -> ok={ok} | {msg}", flush=True)
        print("Sources used per chunk:", sources, flush=True)
        assert ok
        assert len(set(sources.values())) >= 2, "Expected chunks from at least 2 peers in parallel"
    finally:
        for n in nodes:
            n.stop_standalone_rx()
        for s in socks:
            s.close()
        shutil.rmtree(tmp, ignore_errors=True)


def main():
    run_case("Clean link", loss=0.0, reorder=0.0, max_workers=4)
    run_case("Light loss + reorder", loss=0.02, reorder=0.02, max_workers=2)
    print("\nSTEP 2 PASSED!", flush=True)


if __name__ == "__main__":
    main()