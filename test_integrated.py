"""
Integration tests for the full stack (A's RUDP + B's modules + C's storage).
Run:   python test_integrated.py        (about 40 s)

Each peer is wired exactly like demo_cli.py. Tests:
  1. join_takes_share      - a late joiner receives the catalog AND takes over exactly
                             the chunks the placement function assigns to it
  2. multi_source_download - a download verifies and uses at least 2 different peers
  3. failover_download     - a source is killed while still in the peer table; the
                             download still completes with a matching hash, quickly
  4. chat_not_blocked      - after a peer crashes, chat to the survivors is not delayed
  5. share_confirms_holders- every recorded holder really has the chunk (STORE_OK)
"""
import hashlib
import os
import shutil
import tempfile
import threading
import time
from pathlib import Path

import config
from channels import UdpDiscoveryChannel
from chat import Chat
from join_sync import JoinSync
from membership import Membership, new_peer_id
from router import Router
from rudp import RUDPSocket
from rudp_adapter import RUDPTransport
from storage import assign_replicas
from storage_bridge import (DiskChunkStoreAdapter, RouterStorageService,
                            SharedCatalog, assign_for_joinsync)


class IPeer:
    """One peer, wired like demo_cli.py."""

    def __init__(self, name, root):
        self.name = name
        self.id = new_peer_id()
        self.rudp = RUDPSocket(port=0, host="127.0.0.1", peer_id=self.id)
        self.transport = RUDPTransport(self.rudp)
        self.router = Router(self.id, self.transport)
        self.channel = UdpDiscoveryChannel(mode="localhost")
        self.membership = Membership(self.id, name, self.rudp.addr[1], self.channel,
                                     interval=0.3, timeout=1.5)
        self.chat = Chat(self.id, self.router, self.membership)
        self.store = DiskChunkStoreAdapter(Path(root) / name / "store", self.id)
        self.catalog = SharedCatalog()
        self.svc = RouterStorageService(self.id, self.router, self.membership, self.store,
                                        self.catalog, serve_catalog=False)
        self.sync = JoinSync(self.id, self.router, self.membership, self.catalog, self.store,
                             assign_for_joinsync, self.svc.fetch_chunk)
        self.chat_log = []
        self.chat.on_chat(lambda s, t, ts: self.chat_log.append(t))

    def start(self):
        self.membership.start()
        self.chat.start()

    def stop(self, graceful=True):
        self.chat.stop()
        self.membership.stop(graceful=graceful)
        self.transport.close()
        self.rudp.close()


def wait_until(cond, timeout, step=0.1):
    end = time.time() + timeout
    while time.time() < end:
        if cond():
            return True
        time.sleep(step)
    return cond()


def sha(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def build_group(root, n=3, size=2_621_440):
    """n peers, the first one shares a file. Returns (peers, file_path, share_info)."""
    peers = [IPeer(nm, root) for nm in ("alice", "bob", "carol", "erin")[:n]]
    for p in peers:
        p.start()
    for p in peers:
        assert p.membership.wait_for_peers(n - 1, 10), "peers did not discover each other"
    src = Path(root) / "source.bin"
    src.write_bytes(os.urandom(size))
    info = peers[0].svc.share_file(src, replication=2)
    # wait until every peer knows the file (catalog broadcast by share_file)
    assert wait_until(lambda: all(p.catalog.files() for p in peers), 10), "catalog not propagated"
    return peers, src, info


def test_join_takes_share(root):
    peers, src, info = build_group(root, n=3)
    fid = info["manifest"]["file_id"]
    n_chunks = info["manifest"]["num_chunks"]
    dave = IPeer("dave", root)
    dave.start()
    res = dave.sync.run(wait_for_peer=10)
    print("  join result:", res)
    ids = sorted([p.id for p in peers] + [dave.id])
    expected = {i for i in range(n_chunks) if dave.id in assign_replicas(fid, n_chunks, ids, 2)[i]}
    have = set(dave.store.chunks_for_file(fid))
    print("  expected chunks:", sorted(expected), " dave holds:", sorted(have))
    assert res["catalog_from"] is not None and not res["failed"]
    assert have == expected, "late joiner must hold exactly its assigned chunks"
    for p in peers + [dave]:
        p.stop()


def test_multi_source_and_share_confirmed(root):
    peers, src, info = build_group(root, n=3)
    fid = info["manifest"]["file_id"]
    assert info["unconfirmed"] == [], "every holder should confirm with STORE_OK"
    # every holder recorded in the catalog really holds the chunk
    cat = peers[0].catalog.entry(fid)
    by_id = {p.id: p for p in peers}
    for idx, holders in cat["locations"].items() if "locations" in cat else []:
        for h in holders:
            assert by_id[h].store.get_chunk(fid, int(idx)) is not None, "recorded holder lacks chunk"
    dave = IPeer("dave", root)
    dave.start()
    dave.sync.run(wait_for_peer=10)
    out = Path(root) / "dave_out.bin"
    ok, msg, srcs = dave.svc.download_file_parallel(fid, out)
    print("  download:", ok, "| distinct sources:", len(set(srcs.values())), "|", msg[:50])
    assert ok and sha(out) == sha(src)
    assert len(set(srcs.values()) - {dave.id}) >= 2, "should use at least two source peers"
    for p in peers + [dave]:
        p.stop()


def test_failover_download(root):
    peers, src, info = build_group(root, n=3)
    fid = info["manifest"]["file_id"]
    dave = IPeer("dave", root)
    dave.start()
    dave.sync.run(wait_for_peer=10)
    # drop dave's own copies so the download has to fetch from the network
    for (idx) in list(range(info["manifest"]["num_chunks"])):
        try:
            dave.store.delete_chunk(fid, idx)
        except Exception:
            pass
    victim = peers[1]
    victim.stop(graceful=False)          # crash: no LEAVE, still in dave's peer table
    out = Path(root) / "dave_failover.bin"
    t0 = time.time()
    ok, msg, srcs = dave.svc.download_file_parallel(fid, out)
    took = time.time() - t0
    print("  failover download ok=%s in %.1fs; victim served: %s"
          % (ok, took, victim.id in srcs.values()))
    assert ok and sha(out) == sha(src), "file must complete with a matching hash"
    assert victim.id not in srcs.values()
    assert took < 20, "failover should not take long (took %.1fs)" % took
    for p in (peers[0], peers[2], dave):
        p.stop()


def test_chat_not_blocked(root):
    a, b, c = [IPeer(n, root) for n in ("a", "b", "c")]
    for p in (a, b, c):
        p.start()
    for p in (a, b, c):
        assert p.membership.wait_for_peers(2, 10)
    c.stop(graceful=False)               # crash, still in a's table
    t0 = time.time()
    for i in range(20):
        a.chat.send("m%d" % i)
    ok = wait_until(lambda: len(b.chat_log) == 20, 8)
    print("  b got %d/20 chat messages in %.1fs while c was dead" % (len(b.chat_log), time.time() - t0))
    assert ok and b.chat_log == ["m%d" % i for i in range(20)]
    a.stop()
    b.stop()


if __name__ == "__main__":
    import logging
    logging.basicConfig(level=logging.ERROR)
    for fn in (test_join_takes_share, test_multi_source_and_share_confirmed,
               test_failover_download, test_chat_not_blocked):
        root = tempfile.mkdtemp(prefix="itest_")
        t0 = time.time()
        print("RUN ", fn.__name__)
        try:
            fn(root)
        finally:
            shutil.rmtree(root, ignore_errors=True)
        print("PASS", fn.__name__, "(%.1fs)" % (time.time() - t0))
    print("ALL INTEGRATION TESTS PASSED")
