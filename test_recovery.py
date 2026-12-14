"""
Recovery tests for rudp.py - the failures seen on real devices.
   python test_recovery.py            (uses rudp.py from this folder)
"""
import queue
import sys
import time

import rudp
from rudp import RUDPSocket, LossyLink

fails = 0


def check(name, cond, detail=""):
    global fails
    print(("PASS  " if cond else "FAIL  ") + name + (("  - " + detail) if detail and not cond else ""))
    fails += (not cond)


def try_recv(r, timeout=4):
    try:
        return r.recv(timeout=timeout)[2]
    except queue.Empty:
        return None


# 1) one failed send must not poison the channel ------------------------------------------------
tx = RUDPSocket(max_retx=3)
peer = ("127.0.0.1", 47301)
try:
    tx.send(peer, b"x", stream=1, timeout=30)
except ConnectionError:
    pass
rx = RUDPSocket(port=47301)
ok = 0
for i in range(3):
    try:
        tx.send(peer, b"hello %d" % i, stream=1, timeout=30)
        ok += 1
    except ConnectionError:
        pass
got = [try_recv(rx, 2) for _ in range(3)]
check("1 channel heals after a failed send (peer comes back)", ok == 3 and got == [b"hello 0", b"hello 1", b"hello 2"],
      f"{ok}/3 sends succeeded, got {got}")
tx.close(); rx.close()

# 2) receiver restarts on the same port ----------------------------------------------------------
rx1 = RUDPSocket(port=47302)
tx = RUDPSocket(max_retx=6)
for i in range(5):
    tx.send(("127.0.0.1", 47302), b"a%d" % i, stream=1)
    try_recv(rx1, 2)
rx1.close()
rx2 = RUDPSocket(port=47302)                       # restarted process: new id, empty state
msgs = []
for m in (b"after-restart-1", b"after-restart-2"):
    try:
        tx.send(("127.0.0.1", 47302), m, stream=1, timeout=20)
    except ConnectionError:
        pass
    msgs.append(try_recv(rx2, 3))
check("2 receiver restart: messages still delivered", msgs == [b"after-restart-1", b"after-restart-2"], f"got {msgs}")
tx.close(); rx2.close()

# 3) sender restarts on the same port -------------------------------------------------------------
rx = RUDPSocket(port=47303)
tx1 = RUDPSocket(port=47304)
for i in range(5):
    tx1.send(("127.0.0.1", 47303), b"b%d" % i, stream=0)
    try_recv(rx, 2)
tx1.close()
tx2 = RUDPSocket(port=47304)                       # same address, new process
msgs = []
for m in (b"new-session-1", b"new-session-2"):
    tx2.send(("127.0.0.1", 47303), m, stream=0, timeout=20)
    msgs.append(try_recv(rx, 3))
check("3 sender restart: messages still delivered", msgs == [b"new-session-1", b"new-session-2"], f"got {msgs}")
tx2.close(); rx.close()


# 4) outage in the middle of a session, with HALF a message already delivered ----------------------
class DropFrom(LossyLink):
    drop_from = None
    def send(self, sock, pkt, addr):
        p = rudp.unpack(pkt)
        if p and p[0].type == rudp.T_DATA and self.drop_from is not None and p[0].seq >= self.drop_from:
            return
        super().send(sock, pkt, addr)

link = DropFrom()
rx = RUDPSocket(port=47305)
tx = RUDPSocket(link=link, max_retx=3)
dst = ("127.0.0.1", 47305)
first = []
for i in range(3):
    tx.send(dst, b"m%d" % i, stream=1)
    first.append(try_recv(rx, 2))
link.drop_from = tx._chans[(dst, 1)].next_seq + 2     # first 2 packets of the next message arrive, the rest are lost
try:
    tx.send(dst, b"Z" * 3500, stream=1, timeout=30)    # 4 packets, half delivered, then the link dies
    failed = False
except ConnectionError:
    failed = True
link.drop_from = None                                   # link is back
after = []
for m in (b"back-1", b"back-2"):
    try:
        tx.send(dst, m, stream=1, timeout=20)
    except ConnectionError:
        pass
    after.append(try_recv(rx, 3))
check("4 outage mid-message: sender gives up, later messages arrive intact and in order",
      failed and first == [b"m0", b"m1", b"m2"] and after == [b"back-1", b"back-2"], f"failed={failed} after={after}")
tx.close(); rx.close()

print("\n" + ("ALL RECOVERY TESTS PASSED" if not fails else f"{fails} TEST(S) FAILED"))
sys.exit(1 if fails else 0)
