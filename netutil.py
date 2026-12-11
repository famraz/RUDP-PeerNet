"""
netutil.py - tiny LAN helpers.  Only plain BSD-socket calls, so each function ports 1:1 to C++.

local_ip()          -> the IPv4 address of the interface the OS would use for LAN traffic.
                       (UDP connect() only selects a route; NO packet is sent.)
subnet_broadcast()  -> directed broadcast address for that IP, e.g. 192.168.43.12 -> 192.168.43.255
                       Assumes the common /24 netmask. Phone hotspots (especially iPhone, which uses
                       a very small subnet) may differ: then rely on --known, or pass --bcast.
"""
import socket
import struct


def local_ip(probe="10.255.255.255"):
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        s.connect((probe, 1))
        return s.getsockname()[0]
    except OSError:
        return None
    finally:
        s.close()


def subnet_broadcast(ip, prefix=24):
    n = struct.unpack("!I", socket.inet_aton(ip))[0]
    host_bits = (1 << (32 - prefix)) - 1
    return socket.inet_ntoa(struct.pack("!I", n | host_bits))
