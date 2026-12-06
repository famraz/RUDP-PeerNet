"""Run an independent P2P storage peer process in its own terminal."""
import argparse
import json
import sys
import threading
import time
import traceback
from pathlib import Path
from typing import Dict, Optional, Tuple

from rudp import RUDPSocket
from storage import (
    DEFAULT_CHUNK_SIZE,
    LocalChunkStore,
    assign_replicas,
    build_manifest,
    read_chunk_from_file,
)
from transfer import StorageNode


def parse_peers(spec: str) -> Dict[int, Tuple[str, int]]:
    """
    Format: "1:127.0.0.1:5001,2:127.0.0.1:5002,3:127.0.0.1:5003"
    """
    peers: Dict[int, Tuple[str, int]] = {}
    if not spec.strip():
        return peers
    for item in spec.split(","):
        pid_str, host, port_str = item.strip().split(":")
        peers[int(pid_str)] = (host.strip(), int(port_str.strip()))
    return peers


def main() -> None:
    parser = argparse.ArgumentParser(description="Standalone P2P storage peer runner")
    parser.add_argument("--id", type=int, required=True, help="This peer's ID (e.g., 1)")
    parser.add_argument("--port", type=int, required=True, help="UDP port to bind (e.g., 5001)")
    parser.add_argument("--host", type=str, default="127.0.0.1", help="Bind host")
    parser.add_argument(
        "--peers",
        type=str,
        required=True,
        help='All peers as "id:host:port,..." e.g. "1:127.0.0.1:5001,2:127.0.0.1:5002,3:127.0.0.1:5003"',
    )
    parser.add_argument(
        "--data-dir",
        type=str,
        default="./live_data",
        help="Persistent directory for chunks, manifests, and downloads",
    )
    args = parser.parse_args()

    peer_map = parse_peers(args.peers)
    if args.id not in peer_map:
        peer_map[args.id] = (args.host, args.port)

    data_root = Path(args.data_dir) / f"peer_{args.id}"
    data_root.mkdir(parents=True, exist_ok=True)
    manifest_dir = data_root / "manifests"
    manifest_dir.mkdir(parents=True, exist_ok=True)

    sock = RUDPSocket(port=args.port, host=args.host, peer_id=args.id)
    store = LocalChunkStore(data_root / "store", args.id)

    node = StorageNode(
        rudp_sock=sock,
        peer_id=args.id,
        store=store,
        peer_addr_lookup=lambda target_id, m=peer_map: m.get(target_id),
    )
    node.start_standalone_rx()

    print(f"[Peer {args.id}] Listening on {args.host}:{args.port} | Data: {data_root}", flush=True)
    print(
        "Commands: share <file_path> [replication] | download <manifest_json_path> [out_path] | peers | quit",
        flush=True,
    )

    active_dl_thread: Optional[threading.Thread] = None
    exit_reason = "normal"

    try:
        while True:
            try:
                raw = input(f"peer{args.id}> ").strip()
            except EOFError:
                exit_reason = "EOFError on stdin"
                break
            except KeyboardInterrupt:
                exit_reason = "KeyboardInterrupt (Ctrl+C)"
                break

            if not raw:
                continue

            parts = raw.split()
            cmd = parts[0].lower()

            if cmd in ("quit", "exit"):
                exit_reason = f"command '{cmd}'"
                break

            elif cmd == "peers":
                print(json.dumps(peer_map, indent=2), flush=True)

            elif cmd == "share":
                if len(parts) < 2:
                    print("Usage: share <file_path> [replication]", flush=True)
                    continue
                src_path = Path(parts[1].strip('"'))
                repl = int(parts[2]) if len(parts) >= 3 else 2
                if not src_path.exists():
                    print(f"File not found: {src_path}", flush=True)
                    continue

                manifest = build_manifest(src_path, chunk_size=DEFAULT_CHUNK_SIZE)
                file_id = manifest["file_id"]
                all_ids = sorted(peer_map.keys())
                placements = assign_replicas(
                    file_id, manifest["num_chunks"], all_ids, replication=repl
                )

                for idx, holders in placements.items():
                    if args.id in holders:
                        chunk_bytes = read_chunk_from_file(src_path, idx, manifest["chunk_size"])
                        store.put_chunk(file_id, idx, chunk_bytes, manifest["chunk_hashes"][idx])

                package = {
                    "manifest": manifest,
                    "chunk_locations": {str(k): v for k, v in placements.items()},
                }
                pkg_path = manifest_dir / f"{file_id[:12]}.json"
                pkg_path.write_text(json.dumps(package, indent=2), encoding="utf-8")

                shared_dir = Path(args.data_dir) / "shared_manifests"
                shared_dir.mkdir(parents=True, exist_ok=True)
                shared_pkg_path = shared_dir / f"{file_id[:12]}.json"
                shared_pkg_path.write_text(json.dumps(package, indent=2), encoding="utf-8")

                print(
                    f"Shared '{src_path.name}' ({manifest['num_chunks']} chunks, file_id={file_id[:12]}...)",
                    flush=True,
                )
                print(f"Manifest saved to: {shared_pkg_path}", flush=True)
                print(f"Replica map: {placements}", flush=True)

            elif cmd == "download":
                if len(parts) < 2:
                    print("Usage: download <manifest_json_path> [out_path]", flush=True)
                    continue
                pkg_path = Path(parts[1].strip('"'))
                if not pkg_path.exists():
                    print(f"Manifest not found: {pkg_path}", flush=True)
                    continue

                pkg = json.loads(pkg_path.read_text(encoding="utf-8"))
                manifest = pkg["manifest"]
                chunk_locations = {int(k): v for k, v in pkg["chunk_locations"].items()}
                raw_name = (
                    manifest.get("file_name")
                    or manifest.get("filename")
                    or manifest.get("name")
                    or f"{manifest['file_id'][:12]}.bin"
                )
                default_out = data_root / f"downloaded_{raw_name}"
                out_path = Path(parts[2].strip('"')) if len(parts) >= 3 else default_out

                def run_dl():
                    t0 = time.time()
                    print(
                        f"\n  Starting download of '{raw_name}' ({manifest['num_chunks']} chunks)...",
                        flush=True,
                    )
                    try:
                        def on_done(c_idx, src_pid, done, total):
                            print(f"  [Chunk {c_idx} <- Peer {src_pid}] ({done}/{total})", flush=True)

                        ok, msg, sources = node.download_file_parallel(
                            manifest=manifest,
                            chunk_locations=chunk_locations,
                            out_path=str(out_path),
                            max_workers=3,
                            max_attempts_per_chunk=6,
                            on_chunk_done=on_done,
                        )
                        dt = time.time() - t0
                        print(f"[Download finished in {dt:.2f}s] ok={ok} | {msg}", flush=True)
                        print(f"[Sources]: {sources}\npeer{args.id}> ", end="", flush=True)
                    except Exception:
                        print("\n[Download thread crashed with exception]:", flush=True)
                        traceback.print_exc()
                        print(f"peer{args.id}> ", end="", flush=True)

                active_dl_thread = threading.Thread(target=run_dl, daemon=True)
                active_dl_thread.start()

            else:
                print("Unknown command. Try: share, download, peers, quit", flush=True)
    except Exception:
        exit_reason = "unhandled exception in main loop"
        traceback.print_exc()
    finally:
        if active_dl_thread and active_dl_thread.is_alive():
            print(f"\n[Peer {args.id}] Waiting for active download to finish...", flush=True)
            active_dl_thread.join(timeout=30.0)
        print(f"\n[Peer {args.id}] Shutting down (reason: {exit_reason})...", flush=True)
        node.stop_standalone_rx()
        try:
            sock.close()
        except Exception:
            pass
        sys.exit(0)


if __name__ == "__main__":
    main()