"""
Tests for Member B's modules. Run:   python test_member_b.py     (or: pytest -q)

  test_membership_fake   - join, graceful LEAVE, crash eviction
  test_chat_under_loss   - 3 senders x 1000 msgs, 25% loss + duplicates + reordering
  test_join_sync         - 4th peer joins, gets catalog, fetches ITS chunks, hash-checked
  test_real_udp_localhost- 3 peers on real UDP sockets (discovery + chat)
"""
import logging
import os
import random
import threading
import time

import config
import mock_c
from channels import PlainUdpTransport, UdpDiscoveryChannel
from chat import Chat
from fake_net import FakeNetwork
from join_sync import JoinSync
from membership import Membership, new_peer_id
from router import Router


class Node:
    """One simulated peer wired to a FakeNetwork."""

    def __init__(self, net, idx, interval=0.2, timeout=1.2, with_storage=False):
        self.id = new_peer_id()
        self.addr = ("10.0.0.%d" % idx, 9000 + idx)
        self.transport = net.transport(self.addr)
        self.channel = net.channel(self.addr)
        self.router = Router(self.id, self.transport)
        self.membership = Membership(self.id, "n%d" % idx, self.addr[1], self.channel,
                                     interval=interval, timeout=timeout)
        self.chat = Chat(self.id, self.router, self.membership)
        self.received = {}                       # sender_id -> [texts in delivery order]
        self.leaves = []
        self.chat.on_chat(lambda s, t, ts: self.received.setdefault(s, []).append(t))
        self.membership.on_leave(lambda pid, why: self.leaves.append((pid, why)))
        self.store = self.catalog = self.sync = None
        if with_storage:
            self.store, self.catalog = mock_c.ChunkStore(), mock_c.Catalog()
            mock_c.ChunkServer(self.router, self.store)
            client = mock_c.ChunkClient(self.router)
            self.sync = JoinSync(self.id, self.router, self.membership, self.catalog,
                                 self.store, mock_c.assign, client.fetch)

    def start(self):
        self.membership.start()
        self.chat.start()

    def stop(self, graceful=True):
        self.chat.stop()
        self.membership.stop(graceful=graceful)
        self.transport.close()


def wait_until(cond, timeout, step=0.05):
    end = time.time() + timeout
    while time.time() < end:
        if cond():
            return True
        time.sleep(step)
    return cond()


def test_membership_fake():
    net = FakeNetwork(seed=1)
    nodes = [Node(net, i) for i in (1, 2, 3)]
    for n in nodes:
        n.start()
    for n in nodes:
        assert n.membership.wait_for_peers(2, 5), "peers should discover each other"
    # graceful leave -> removed quickly with reason "leave"
    nodes[2].stop(graceful=True)
    assert wait_until(lambda: (nodes[2].id, "leave") in nodes[0].leaves, 2)
    assert nodes[2].id not in nodes[0].membership.get_peers()
    # crash (no LEAVE) -> evicted by timeout
    t0 = time.time()
    nodes[1].stop(graceful=False)
    assert wait_until(lambda: (nodes[1].id, "timeout") in nodes[0].leaves, 4)
    print("  crash evicted after %.2fs (timeout=%.1fs)" % (time.time() - t0, nodes[0].membership.timeout))
    nodes[0].stop()
    net.close()


def test_chat_under_loss():
    N = 1000
    net = FakeNetwork(loss=0.25, dup=0.10, reorder=0.30, seed=7)
    nodes = [Node(net, i, interval=0.2, timeout=2.0) for i in (1, 2, 3)]
    for n in nodes:
        n.start()
    for n in nodes:
        assert n.membership.wait_for_peers(2, 10)

    def blast(node):
        for i in range(N):
            node.chat.send("%d:%d" % (node.id, i))
    threads = [threading.Thread(target=blast, args=(n,)) for n in nodes]
    t0 = time.time()
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    def done():
        return all(len(r.received.get(s.id, [])) == N
                   for r in nodes for s in nodes if r is not s)
    ok = wait_until(done, 90)
    print("  converged=%s in %.1fs; network sent=%d dropped=%d duplicated=%d"
          % (ok, time.time() - t0, net.sent, net.dropped, net.duplicated))
    for r in nodes:
        print("  node stats:", dict(r.chat.stats))
    assert ok, "not every message was delivered"
    for r in nodes:
        for s in nodes:
            if r is s:
                continue
            expected = ["%d:%d" % (s.id, i) for i in range(N)]
            assert r.received[s.id] == expected, "order/duplicate violation"
    for n in nodes:
        n.stop()
    net.close()


def test_join_sync():
    net = FakeNetwork(seed=3)
    old = [Node(net, i, with_storage=True) for i in (1, 2, 3)]
    for n in old:
        n.start()
    for n in old:
        assert n.membership.wait_for_peers(2, 5)
    data = os.urandom(512 * 1024)
    peers = {n.id: {"store": n.store, "catalog": n.catalog} for n in old}
    hashes = mock_c.seed_file("movie.bin", data, 64 * 1024, peers, R=2)

    new = Node(net, 4, with_storage=True)
    new.start()
    result = new.sync.run(wait_for_peer=5)
    print("  join result:", result)
    assert result["catalog_from"] is not None and not result["failed"]
    all_ids = sorted([n.id for n in old] + [new.id])
    expected = {("movie.bin", i) for i in range(len(hashes))
                if new.id in mock_c.assign("movie.bin", i, all_ids, 2)}
    assert set(new.store.list_chunks()) == expected, "chunk directory must match assign()"
    for f, i in expected:
        assert mock_c.sha256_hex(new.store.get(f, i)) == hashes[i]
    # existing peers learned the new holder through HAVE_CHUNK
    assert wait_until(lambda: all(new.id in old[0].catalog.holders("movie.bin", i)
                                  for _, i in expected), 2)
    # hand-over never drops a chunk below R live replicas
    for n in old:
        n.sync.drop_unassigned()
    everyone = old + [new]
    for i in range(len(hashes)):
        copies = sum(1 for n in everyone if n.store.has("movie.bin", i))
        assert copies >= 2, "chunk %d fell below R=2" % i
    for n in everyone:
        n.stop()
    net.close()


def test_real_udp_localhost():
    class RealNode:
        def __init__(self, name):
            self.id = new_peer_id()
            self.transport = PlainUdpTransport("127.0.0.1", 0)
            self.router = Router(self.id, self.transport)
            self.membership = Membership(self.id, name, self.transport.local_addr[1],
                                         UdpDiscoveryChannel(mode="localhost"),
                                         interval=0.2, timeout=1.0)
            self.chat = Chat(self.id, self.router, self.membership)
            self.got = []
            self.chat.on_chat(lambda s, t, ts: self.got.append(t))
            self.membership.start()
            self.chat.start()

        def stop(self):
            self.chat.stop()
            self.membership.stop()
            self.transport.close()

    nodes = [RealNode("r%d" % i) for i in range(3)]
    for n in nodes:
        assert n.membership.wait_for_peers(2, 5)
    for i in range(50):
        nodes[0].chat.send("m%d" % i)
    assert wait_until(lambda: all(len(n.got) == 50 for n in nodes[1:]), 10)
    assert nodes[1].got == ["m%d" % i for i in range(50)]
    for n in nodes:
        n.stop()


if __name__ == "__main__":
    logging.basicConfig(level=logging.WARNING)
    random.seed(0)
    for fn in (test_membership_fake, test_chat_under_loss, test_join_sync, test_real_udp_localhost):
        t0 = time.time()
        print("RUN ", fn.__name__)
        fn()
        print("PASS", fn.__name__, "(%.1fs)" % (time.time() - t0))
    print("ALL TESTS PASSED")
