"""Standalone test for Step 3: mid-download source peer crash & automatic replica failover."""
import os
import shutil
import tempfile
import threading
import time
from pathlib import Path

from rudp import RUDPSocket
from storage import (
    DEFAULT_CHUNK_SIZE,
    LocalChunkStore,
    assign_replicas,
    build_manifest,
    read_chunk_from_file,
)
from transfer import StorageNode


def main():
    print("[1/4] Setting up 2.5 MB file and 4 peers...", flush=True)
    tmp = Path(tempfile.mkdtemp(prefix="p2p_step3_"))
    nodes = []
    socks = []
    try:
        src_file = tmp / "crash_test_2_5mb.bin"
        src_file.write_bytes(os.urandom(int(2.5 * 1024 * 1024)))
        manifest = build_manifest(src_file, chunk_size=DEFAULT_CHUNK_SIZE)

        peer_ids = [1, 2, 3, 4]
        placements = assign_replicas(manifest["file_id"], manifest["num_chunks"], peer_ids, replication=2)

        addr_map = {}
        stores = {}
        for pid in peer_ids:
            sock = RUDPSocket(port=0, host="127.0.0.1", peer_id=pid)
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

        # Pick Peer 1 to crash shortly after download begins
        victim_pid = 1
        crashed_event = threading.Event()

        def kill_victim_after_delay():
            time.sleep(0.15)
            print(f"\n[!] SIMULATING CRASH: Killing Peer {victim_pid} mid-download!", flush=True)
            nodes[victim_pid - 1].stop_standalone_rx()
            socks[victim_pid - 1].close()
            crashed_event.set()

        killer = threading.Thread(target=kill_victim_after_delay, daemon=True)
        killer.start()

        print("[2/4] Starting download on Peer 4...", flush=True)
        out_file = tmp / "peer4_recovered.bin"
        used_sources = []

        def on_done(c_idx, src_pid, done, total):
            used_sources.append(src_pid)
            print(f"  Chunk {c_idx} received from Peer {src_pid} ({done}/{total})", flush=True)

        ok, msg, sources = nodes[3].download_file_parallel(
            manifest=manifest,
            chunk_locations=placements,
            out_path=str(out_file),
            max_workers=3,
            max_attempts_per_chunk=5,
            on_chunk_done=on_done,
        )

        print(f"[3/4] Download finished -> ok={ok} | {msg}", flush=True)
        print(f"[4/4] Victim crashed={crashed_event.is_set()}, chunks from victim={used_sources.count(victim_pid)}", flush=True)
        assert ok, f"Expected failover to succeed, got: {msg}"
        assert crashed_event.is_set()
        print("\nSTEP 3 PASSED!", flush=True)
    finally:
        for n in nodes:
            n.stop_standalone_rx()
        for s in socks:
            try:
                s.close()
            except Exception:
                pass
        shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    main()