"""
netcheck.py - preflight check BEFORE running demo_cli.py on two devices.
It tests the exact ports and paths the app uses and tells you which one is blocked.

  Device 1:   python netcheck.py listen
  Device 2:   python netcheck.py probe <DEVICE1_IP>

Ports used (same as the app):  UDP 50000 = discovery (heartbeats),  UDP 6001 = data (RUDP).
If both ends run on ONE machine for a dry run:   listen --port 6001   and   probe 127.0.0.1 --port 6002

What the probe checks
  T1  unicast to the listener's data port        -> listener firewall allows inbound 6001, route works
  T2  listener -> your data port, unsolicited    -> YOUR firewall allows inbound 6001
  T3  broadcast to the subnet / 255.255.255.255  -> broadcast discovery would work
  T4  unicast to the listener's discovery port   -> '--known <ip>' discovery would work
Only plain BSD-socket calls are used (socket, bind, sendto, recvfrom, select) so it ports to C++ directly.
"""
import argparse
import select
import socket
import sys
import time

from netutil import local_ip, subnet_broadcast

DISCOVERY_PORT = 50000


def udp_socket(port, broadcast=False, reuse=False):
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    if reuse:
        s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        if hasattr(socket, "SO_REUSEPORT"):
            try:
                s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)
            except OSError:
                pass
    if broadcast:
        s.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
    s.bind(("0.0.0.0", port))
    return s


def recv_until(sock, deadline, want):
    """Collect datagrams until `want` (set of tags) are all seen or time is up. Returns the tags seen."""
    seen = set()
    while time.time() < deadline and not want <= seen:
        r, _, _ = select.select([sock], [], [], 0.1)
        if not r:
            continue
        try:
            data, _addr = sock.recvfrom(2048)
        except (ConnectionResetError, OSError):
            continue
        for tag in want:
            if data.startswith(tag.encode()):
                seen.add(tag)
    return seen


# ---------------------------------------------------------------- listener
def listen(a):
    ip = local_ip()
    print(f"[listen] this device's LAN IP: {ip}")
    print(f"[listen] on the other device run:  python netcheck.py probe {ip}")
    data = udp_socket(a.port)                         # unicast tests
    disc = udp_socket(DISCOVERY_PORT, broadcast=True, reuse=True)
    out = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)   # unsolicited sender (ephemeral port)
    print(f"[listen] waiting on UDP {a.port} and UDP {DISCOVERY_PORT} ... Ctrl+C to stop\n")
    try:
        while True:
            r, _, _ = select.select([data, disc], [], [], 0.5)
            for s in r:
                try:
                    msg, addr = s.recvfrom(2048)
                except (ConnectionResetError, OSError):
                    continue
                kind = msg.split(b":")[0].decode(errors="replace")
                where = "data" if s is data else "discovery"
                print(f"[listen] got {kind} on {where} port from {addr[0]}:{addr[1]}")
                reply_port = int(msg.split(b":")[1]) if b":" in msg else a.port
                if kind == "NC-PING":                  # T1 + T2
                    s.sendto(b"NC-PONG", addr)
                    out.sendto(b"NC-UNSOL", (addr[0], reply_port))
                elif kind == "NC-BCAST":               # T3
                    out.sendto(b"NC-BHEARD", (addr[0], reply_port))
                elif kind == "NC-UCAST":               # T4
                    out.sendto(b"NC-UHEARD", (addr[0], reply_port))
    except KeyboardInterrupt:
        pass


# ------------------------------------------------------------------ prober
def probe(a):
    me = local_ip()
    target = a.target
    print(f"[probe] my LAN IP: {me}   target: {target}\n")
    s = udp_socket(a.port, broadcast=True)
    results = []

    # T1 + T2
    s.sendto(f"NC-PING:{a.port}".encode(), (target, a.listener_port))
    seen = recv_until(s, time.time() + 3.0, {"NC-PONG", "NC-UNSOL"})
    results.append(("T1 unicast to listener data port (UDP %d)" % a.listener_port, "NC-PONG" in seen,
                    "Allow inbound UDP %d on the LISTENER device (firewall rule, Private network) and check the IP is right."
                    % a.listener_port))
    results.append(("T2 listener -> my data port (UDP %d, unsolicited)" % a.port, "NC-UNSOL" in seen,
                    "Allow inbound UDP %d on THIS device (run the firewall command as Administrator)." % a.port))

    # T3 broadcast
    bcasts = ["255.255.255.255"] + ([subnet_broadcast(me)] if me else [])
    bcasts = bcasts + a.bcast
    for b in bcasts:
        try:
            s.sendto(f"NC-BCAST:{a.port}".encode(), (b, DISCOVERY_PORT))
        except OSError as e:
            print(f"[probe] note: send to broadcast {b} failed: {e}")
    seen = recv_until(s, time.time() + 3.0, {"NC-BHEARD"})
    results.append(("T3 broadcast to %s on UDP %d" % (", ".join(bcasts), DISCOVERY_PORT), "NC-BHEARD" in seen,
                    "Broadcast is blocked or on another subnet. Use  --known <other device IP>  instead (T4), or --bcast <addr>."))

    # T4 known-host unicast to discovery port
    s.sendto(f"NC-UCAST:{a.port}".encode(), (target, DISCOVERY_PORT))
    seen = recv_until(s, time.time() + 3.0, {"NC-UHEARD"})
    results.append(("T4 unicast to discovery port (UDP %d)  [--known]" % DISCOVERY_PORT, "NC-UHEARD" in seen,
                    "Allow inbound UDP %d on the LISTENER device." % DISCOVERY_PORT))

    print("RESULTS")
    for name, ok, hint in results:
        print(f"  {'PASS' if ok else 'FAIL'}  {name}")
        if not ok:
            print(f"        -> {hint}")
    ok1, ok2, ok3, ok4 = (r[1] for r in results)
    print()
    if ok1 and ok2 and (ok3 or ok4):
        how = "--lan" + ("" if ok3 else "  --known %s" % target)
        print(f"READY. Start the app with:  python demo_cli.py --name <you> --port {a.port} {how}")
        if not ok3:
            print("(broadcast did not work, so --known <other device IP> is REQUIRED on both devices)")
    else:
        print("NOT READY. Fix the FAIL lines above, then run this check again.")
    sys.exit(0 if (ok1 and ok2 and (ok3 or ok4)) else 1)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("mode", choices=["listen", "probe"])
    ap.add_argument("target", nargs="?", help="listener IP (probe mode)")
    ap.add_argument("--port", type=int, default=6001, help="this device's data port (default 6001)")
    ap.add_argument("--listener-port", type=int, default=6001, help="listener's data port (probe mode)")
    ap.add_argument("--bcast", nargs="*", default=[], help="extra broadcast address to test")
    a = ap.parse_args()
    if a.mode == "listen":
        listen(a)
    else:
        if not a.target:
            ap.error("probe needs the listener's IP")
        probe(a)
