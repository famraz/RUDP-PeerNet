"""
Integrated CLI for Member A (RUDPSocket), Member B (Membership, Chat, JoinSync, Router),
and Member C (Storage & Transfer).

Run in 3+ terminals:
  python demo_cli.py --name alice --port 6001
  python demo_cli.py --name bob   --port 6002
  python demo_cli.py --name carol --port 6003
"""
import argparse
import logging
import threading
from pathlib import Path

from channels import UdpDiscoveryChannel
from netutil import local_ip, subnet_broadcast
from chat import Chat
from join_sync import JoinSync
from membership import Membership, new_peer_id
from messages import MsgType
from router import Router
from rudp import RUDPSocket
from rudp_adapter import RUDPTransport
from storage_bridge import (
    DiskChunkStoreAdapter,
    RouterStorageService,
    SharedCatalog,
    assign_for_joinsync,
)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--name", required=True)
    ap.add_argument("--port", type=int, required=True, help="RUDP data port for this peer")
    ap.add_argument("--mode", choices=["localhost", "broadcast"], default="localhost")
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--known", nargs="*", default=[], help="extra IPs to send heartbeats to")
    ap.add_argument("--lan", action="store_true",
                    help="cross-device shortcut: same as --mode broadcast --host 0.0.0.0")
    ap.add_argument("--bcast", nargs="*", default=None,
                    help="broadcast address(es) to use instead of the guessed a.b.c.255")
    ap.add_argument("--data-dir", default="./peer_runtime")
    ap.add_argument("-v", "--verbose", action="store_true")
    args = ap.parse_args()

    if args.lan:
        args.mode, args.host = "broadcast", "0.0.0.0"
    if args.mode == "broadcast" and args.host == "127.0.0.1":
        print("note: broadcast mode needs --host 0.0.0.0 (127.0.0.1 is unreachable from other devices); using 0.0.0.0")
        args.host = "0.0.0.0"
    my_ip = local_ip()
    extra_bcast = []
    if args.mode == "broadcast":
        extra_bcast = args.bcast if args.bcast is not None else ([subnet_broadcast(my_ip)] if my_ip else [])

    logging.basicConfig(
        level=logging.INFO if args.verbose else logging.WARNING,
        format="%(asctime)s %(name)s: %(message)s",
    )

    my_id = new_peer_id()
    rudp_sock = RUDPSocket(port=args.port, host=args.host, peer_id=my_id)
    transport = RUDPTransport(rudp_sock)   # non-blocking sends + separate streams for chat / chunks
    router = Router(my_id, transport)
    channel = UdpDiscoveryChannel(mode=args.mode, known_hosts=args.known, extra_broadcast=extra_bcast)
    membership = Membership(my_id, args.name, args.port, channel)
    chat = Chat(my_id, router, membership)

    data_root = Path(args.data_dir) / f"{args.name}_{args.port}"
    store = DiskChunkStoreAdapter(data_root / "store", my_id)
    catalog = SharedCatalog()
    # JoinSync already answers CATALOG_REQUEST, so the storage service must not answer it too
    storage_svc = RouterStorageService(my_id, router, membership, store, catalog, serve_catalog=False)
    sync = JoinSync(
        my_id,
        router,
        membership,
        catalog,
        store,
        assign_for_joinsync,
        storage_svc.fetch_chunk,
    )

    chat.on_chat(lambda s, text, ts: print(f"\r[{membership.get_name(s)}] {text}", flush=True))
    membership.on_join(lambda pid: print(f"\r* {membership.get_name(pid)} joined", flush=True))
    membership.on_leave(lambda pid, why: print(f"\r* {membership.get_name(pid)} left ({why})", flush=True))

    membership.start()
    chat.start()
    if args.mode == "broadcast":
        print(f"LAN IP of this device: {my_ip}   (other devices can use: --known {my_ip})", flush=True)
        print(f"heartbeats go to: {channel._targets}", flush=True)
    print(
        f"I am {args.name} (id {my_id}) on RUDP {args.host}:{args.port}. "
        "Commands: /peers, /stats, /sync, /share <path>, /files, /get <id>, /quit",
        flush=True,
    )

    def run_join_sync():
        res = sync.run(wait_for_peer=5)
        print(f"\r* join sync: {res}", flush=True)

    threading.Thread(target=run_join_sync, daemon=True).start()

    try:
        while True:
            line = input()
            if line == "/quit":
                break
            elif line == "/peers":
                for pid, addr in membership.get_peers().items():
                    print(f"  {membership.get_name(pid)}  id={pid}  {addr[0]}:{addr[1]}", flush=True)
            elif line == "/stats":
                print(
                    f"  chat: {dict(chat.stats)} | local_chunks: {len(store.list_chunks())} | rudp_retx: {rudp_sock.stats['retx']}",
                    flush=True,
                )
            elif line == "/sync":
                peers = membership.get_peers()
                if not peers:
                    print("  (no peers connected to sync from)", flush=True)
                else:
                    for _pid, addr in peers.items():
                        router.send(addr, MsgType.CATALOG_REQUEST, {})
                    print(f"  Requested catalog sync from {len(peers)} peer(s)...", flush=True)
            elif line == "/files":
                fids = catalog.files()
                if not fids:
                    print("  (no files in catalog yet)", flush=True)
                for fid in fids:
                    man = catalog.get_manifest(fid) or {}
                    fname = man.get("filename") or man.get("file_name") or fid[:12]
                    nchunks = man.get("num_chunks", len(catalog.entry(fid)["hashes"]))
                    print(f"  {fid[:12]}...  name={fname}  chunks={nchunks}", flush=True)
            elif line.startswith("/share"):
                parts = line.split(maxsplit=2)
                if len(parts) < 2:
                    print("  Usage: /share <file_path> [replication]", flush=True)
                    continue
                fpath = Path(parts[1].strip('"'))
                repl = int(parts[2]) if len(parts) >= 3 else 2
                if not fpath.exists():
                    print(f"  File not found: {fpath}", flush=True)
                    continue

                def do_share(p=fpath, r=repl):
                    info = storage_svc.share_file(p, replication=r)
                    fid = info["manifest"]["file_id"]
                    print(
                        f"\r* Shared '{p.name}' id={fid[:12]}... ({info['manifest']['num_chunks']} chunks, R={r})",
                        flush=True,
                    )

                threading.Thread(target=do_share, daemon=True).start()
            elif line.startswith("/get"):
                parts = line.split()
                if len(parts) < 2:
                    print("  Usage: /get <file_id_or_prefix> [out_path]", flush=True)
                    continue
                prefix = parts[1].strip()
                matches = [fid for fid in catalog.files() if fid.startswith(prefix)]
                if not matches:
                    print(f"  No catalog file matching '{prefix}'", flush=True)
                    continue
                fid = matches[0]
                man = catalog.get_manifest(fid) or {}
                fname = man.get("filename") or man.get("file_name") or f"{fid[:12]}.bin"
                out_p = Path(parts[2].strip('"')) if len(parts) >= 3 else (data_root / f"dl_{fname}")

                def do_get(target_fid=fid, dest=out_p):
                    ok, msg, srcs = storage_svc.download_file_parallel(
                        target_fid,
                        dest,
                        on_chunk_done=lambda c_idx, spid, done, tot: print(
                            f"\r  [chunk {c_idx} <- {spid}] ({done}/{tot})", flush=True
                        ),
                    )
                    print(f"\r* download ok={ok}: {msg} | sources={srcs}", flush=True)

                threading.Thread(target=do_get, daemon=True).start()
            elif line.strip():
                chat.send(line)
    except (KeyboardInterrupt, EOFError):
        pass

    chat.stop()
    membership.stop(graceful=True)
    transport.close()
    rudp_sock.close()


if __name__ == "__main__":
    main()