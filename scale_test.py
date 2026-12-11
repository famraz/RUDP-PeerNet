"""
One-command end-to-end test of the WHOLE project with N real peers (separate processes).

    python scale_test.py                 # 10 peers (the team's demo size)
    python scale_test.py --peers 50      # target size (needs DISCOVERY_PORT_SPAN >= peers in config.py)

What it does (everything is measured and printed):
  1. starts N-1 peers, waits until every peer has discovered all the others
  2. one peer sends a chat message; checks every peer receives it
  3. one peer shares a file (2+ MB, R=2); checks the catalog reaches the peers
  4. starts the last peer LATE: it must take over its share of chunks (join sync)
  5. the late peer downloads the file from several peers; hash must verify
  6. one peer is killed (crash); another peer downloads the file again from the
     network; hash must verify
  7. chat is sent after the crash; every survivor must still receive it
All peers run on THIS machine (localhost mode). Logs: <workdir>/<name>.log
"""
import argparse
import os
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import time

HERE = os.path.dirname(os.path.abspath(__file__))


class P:
    def __init__(self, i, work, port_base):
        self.name = "p%02d" % i
        self.port = port_base + i
        self.log_path = os.path.join(work, self.name + ".log")
        self.logf = open(self.log_path, "w")
        self.proc = subprocess.Popen(
            [sys.executable, "-u", os.path.join(HERE, "demo_cli.py"), "--name", self.name,
             "--port", str(self.port), "--data-dir", os.path.join(work, "data")],
            cwd=HERE, stdin=subprocess.PIPE, stdout=self.logf, stderr=subprocess.STDOUT, text=True)
        self.t_start = time.time()

    def say(self, line):
        try:
            self.proc.stdin.write(line + "\n")
            self.proc.stdin.flush()
        except (BrokenPipeError, OSError):
            pass

    def text(self):
        with open(self.log_path, errors="replace") as f:
            return f.read()

    def alive(self):
        return self.proc.poll() is None

    def kill(self):
        try:
            self.proc.kill()
        except OSError:
            pass


def wait_for(cond, timeout, step=0.2):
    end = time.time() + timeout
    while time.time() < end:
        if cond():
            return True
        time.sleep(step)
    return cond()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--peers", type=int, default=10)
    ap.add_argument("--port-base", type=int, default=7000)
    ap.add_argument("--file-mb", type=float, default=3.0)
    ap.add_argument("--keep", action="store_true", help="keep the work folder")
    args = ap.parse_args()
    N = args.peers
    assert N >= 4, "need at least 4 peers"
    import config
    if N > config.DISCOVERY_PORT_SPAN:
        print("config.DISCOVERY_PORT_SPAN is %d but you asked for %d peers: raise it in config.py "
              "(localhost mode gives each peer one discovery port)." % (config.DISCOVERY_PORT_SPAN, N))
        return 2

    work = tempfile.mkdtemp(prefix="scale_")
    results = []
    peers = []

    def record(name, ok, detail=""):
        results.append((name, ok, detail))
        print("%-5s %-44s %s" % ("PASS" if ok else "FAIL", name, detail), flush=True)

    try:
        print("work folder:", work, "| peers:", N, flush=True)
        # ---- 1. start N-1 peers, discovery
        t0 = time.time()
        for i in range(1, N):
            peers.append(P(i, work, args.port_base))
            time.sleep(0.15 if N > 20 else 0.05)
        started_ok = wait_for(lambda: all(p.alive() for p in peers), 5)
        count = lambda p: len(re.findall(r"^\r?\* \S+ joined", p.text(), re.M))
        ok = wait_for(lambda: all(count(p) >= N - 2 for p in peers), 120)
        slow = [p.name for p in peers if count(p) < N - 2]
        record("1. discovery (%d peers see each other)" % (N - 1), ok and started_ok,
               "%.1fs%s" % (time.time() - t0, "" if ok else "  missing: %s" % slow[:5]))

        # ---- 2. chat reaches everyone
        tag = "ping%d" % int(time.time())
        t1 = time.time()
        peers[0].say(tag)
        got = {}

        def chat_done():
            for p in peers[1:]:
                if p.name not in got and tag in p.text():
                    got[p.name] = time.time() - t1
            return len(got) == len(peers) - 1
        ok = wait_for(chat_done, 30, 0.1)
        record("2. chat reaches every peer", ok,
               "%d/%d, slowest %.2fs" % (len(got), len(peers) - 1, max(got.values()) if got else -1))

        # ---- 3. share a file
        src = os.path.join(work, "shared.bin")
        with open(src, "wb") as f:
            f.write(os.urandom(int(args.file_mb * 1024 * 1024)))
        t2 = time.time()
        peers[0].say("/share %s 2" % src)
        m = None

        def shared():
            nonlocal m
            m = re.search(r"Shared '.*?' id=([0-9a-f]{12})\.\.\. \((\d+) chunks", peers[0].text())
            return m is not None
        ok = wait_for(shared, 60)
        fid = m.group(1) if m else None
        record("3. file shared (R=2, chunks confirmed)", ok,
               "%.1fs, %s chunks" % (time.time() - t2, m.group(2) if m else "?"))
        sample = peers[1:min(len(peers), 6)]
        for p in sample:
            p.say("/files")
        ok = wait_for(lambda: all((fid or "?") in p.text() for p in sample), 20)
        record("   catalog reached sampled peers", ok, "%d peers checked" % len(sample))

        # ---- 4. late joiner takes its share
        late = P(N, work, args.port_base)
        peers.append(late)
        t3 = time.time()
        jm = None

        def joined():
            nonlocal jm
            jm = re.search(r"join sync: (\{.*\})", late.text())
            return jm is not None
        ok = wait_for(joined, 60)
        fetched = re.search(r"'fetched': (\d+)", jm.group(1)).group(1) if jm else "?"
        failed = "'failed': []" in jm.group(1) if jm else False
        # what SHOULD the late joiner hold? (same placement function every peer uses)
        import hashlib
        from storage import assign_replicas
        ids = []
        for p in peers:
            mm = re.search(r"I am \S+ \(id (\d+)\)", p.text())
            if mm:
                ids.append(int(mm.group(1)))
        full_id = hashlib.sha256(open(src, "rb").read()).hexdigest()[:16]
        n_chunks = int(m.group(2)) if m else 0
        place = assign_replicas(full_id, n_chunks, ids, 2)
        late_id = int(re.search(r"I am \S+ \(id (\d+)\)", late.text()).group(1))
        expected = sum(1 for i in range(n_chunks) if late_id in place[i])
        record("4. late joiner takes over its chunks", ok and failed and fetched == str(expected),
               "fetched %s, expected %d (assigned by placement), %.1fs" % (fetched, expected, time.time() - t3))

        # ---- 5. late joiner downloads, hash verified
        t4 = time.time()
        late.say("/files")
        time.sleep(1.0)
        late.say("/get %s" % fid)
        ok = wait_for(lambda: "download ok=" in late.text(), 90)
        good = "download ok=True" in late.text()
        out = None
        dm = re.search(r"download ok=True: Verified OK \((.*?), sha256", late.text())
        if dm:
            out = dm.group(1)
        same = False
        if out and os.path.exists(out):
            import hashlib
            same = (hashlib.sha256(open(out, "rb").read()).hexdigest()
                    == hashlib.sha256(open(src, "rb").read()).hexdigest())
        srcs = set(re.findall(r"<- (\d+)\]", late.text()))
        record("5. multi-source download verified", ok and good and same,
               "%.1fs, %d distinct source peers" % (time.time() - t4, len(srcs)))

        # ---- 6. crash a peer, another peer downloads from the network
        victim = peers[len(peers) // 2]
        downloader = peers[2]
        victim.kill()
        t5 = time.time()
        downloader.say("/get %s" % fid)
        ok = wait_for(lambda: "download ok=" in downloader.text(), 120)
        good = "download ok=True" in downloader.text()
        record("6. download completes after a peer crashed", ok and good,
               "%.1fs (victim %s)" % (time.time() - t5, victim.name))

        # ---- 7. chat after crash
        survivors = [p for p in peers if p is not victim and p.alive()]
        tag2 = "after%d" % int(time.time())
        t6 = time.time()
        survivors[0].say(tag2)
        got2 = {}

        def chat2():
            for p in survivors[1:]:
                if p.name not in got2 and tag2 in p.text():
                    got2[p.name] = time.time() - t6
            return len(got2) == len(survivors) - 1
        ok = wait_for(chat2, 40, 0.1)
        record("7. chat unaffected by the crashed peer", ok,
               "%d/%d, slowest %.2fs" % (len(got2), len(survivors) - 1, max(got2.values()) if got2 else -1))

        # ---- 7b. burst: every survivor chats at the same moment
        t7 = time.time()
        for p in survivors:
            p.say("burst-%s-1" % p.name)
            p.say("burst-%s-2" % p.name)
        want = 2 * (len(survivors) - 1)

        def burst_done():
            return all(len(re.findall(r"\] burst-", p.text())) >= want for p in survivors)
        ok = wait_for(burst_done, 90, 0.25)
        have = [len(re.findall(r"\] burst-", p.text())) for p in survivors]
        record("7b. chat burst: all peers send at once", ok,
               "%d msgs sent, %.1fs, min received %d/%d per peer"
               % (2 * len(survivors), time.time() - t7, min(have), want))
        # in-order check: each sender's two messages must arrive in order at every peer
        order_ok = True
        for p in survivors:
            txt = p.text()
            for q in survivors:
                if q is p:
                    continue
                i1, i2 = txt.find("burst-%s-1" % q.name), txt.find("burst-%s-2" % q.name)
                if i1 < 0 or i2 < 0 or i1 > i2:
                    order_ok = False
        record("   per-sender order preserved everywhere", order_ok)

        # ---- memory used by all peers (Linux only)
        try:
            rss = 0
            for p in peers:
                if p.alive():
                    with open("/proc/%d/status" % p.proc.pid) as f:
                        for line in f:
                            if line.startswith("VmRSS:"):
                                rss += int(line.split()[1])
            print("      memory: %d peer processes use %.0f MB in total (%.0f MB each)"
                  % (len([p for p in peers if p.alive()]), rss / 1024.0,
                     rss / 1024.0 / max(1, len([p for p in peers if p.alive()]))))
        except OSError:
            pass

        # ---- resource note
        dead = [p.name for p in peers if not p.alive() and p is not victim]
        record("8. no peer crashed unexpectedly", not dead, "died: %s" % dead if dead else "all alive")
    finally:
        for p in peers:
            p.say("/quit")
        time.sleep(1.0)
        for p in peers:
            p.kill()
        if not args.keep and all(ok for _, ok, _ in results):
            shutil.rmtree(work, ignore_errors=True)
        else:
            print("logs kept in", work)
    passed = sum(1 for _, ok, _ in results if ok)
    print("\n%d/%d checks passed" % (passed, len(results)))
    return 0 if passed == len(results) else 1


if __name__ == "__main__":
    sys.exit(main())
