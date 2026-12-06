"""
MOCK message format (integration point #3).

Every packet in the system is built with encode() and read with decode().
If the team's real header differs (the 25-byte binary header from the spec),
change ONLY this file; Membership, Chat and JoinSync never touch raw bytes.

Mock wire format:
    !BBII  = version(1) | type(1) | sender_id(4) | json_length(4)
    then   = JSON payload (utf-8)
    then   = optional raw binary blob (chunk data)
"""
import json
import struct
from collections import namedtuple

VERSION = 1


class MsgType:
    HEARTBEAT = 0x01
    JOIN = 0x02
    JOIN_REPLY = 0x03
    LEAVE = 0x04
    CHAT = 0x10
    PRIVATE_MSG = 0x11
    CHAT_NACK = 0x12
    ACK = 0x20
    CATALOG_REQUEST = 0x30
    CATALOG_REPLY = 0x31
    HAVE_CHUNK = 0x32      # NEW (added by B): "I now store / dropped chunk X"
    STORE_CHUNK = 0x40
    STORE_OK = 0x41
    CHUNK_REQUEST = 0x42
    CHUNK_DATA = 0x43
    CHUNK_ERROR = 0x44
    REPLICATE_REQUEST = 0x45


NAMES = {v: k for k, v in vars(MsgType).items()
         if not k.startswith("_") and isinstance(v, int)}

Message = namedtuple("Message", "type sender payload blob")

_HDR = struct.Struct("!BBII")


def encode(msg_type, sender, payload=None, blob=b""):
    body = json.dumps(payload or {}, separators=(",", ":")).encode("utf-8")
    return _HDR.pack(VERSION, msg_type, sender, len(body)) + body + bytes(blob)


def decode(data):
    """Return a Message, or raise ValueError for anything malformed."""
    if len(data) < _HDR.size:
        raise ValueError("packet too short")
    version, mtype, sender, jlen = _HDR.unpack_from(data)
    if version != VERSION:
        raise ValueError("bad version")
    end = _HDR.size + jlen
    if end > len(data):
        raise ValueError("truncated payload")
    try:
        payload = json.loads(data[_HDR.size:end].decode("utf-8"))
    except (ValueError, UnicodeDecodeError):
        raise ValueError("bad json")
    if not isinstance(payload, dict):
        raise ValueError("payload must be an object")
    return Message(mtype, sender, payload, data[end:])


def peek(data):
    """(type, payload) WITHOUT copying the binary blob. Raises ValueError."""
    if len(data) < _HDR.size:
        raise ValueError("packet too short")
    version, mtype, _sender, jlen = _HDR.unpack_from(data)
    end = _HDR.size + jlen
    if version != VERSION or end > len(data):
        raise ValueError("bad packet")
    try:
        payload = json.loads(bytes(data[_HDR.size:end]).decode("utf-8"))
    except (ValueError, UnicodeDecodeError):
        raise ValueError("bad json")
    return mtype, payload
