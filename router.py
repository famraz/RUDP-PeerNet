"""
Router: glue between the transport (A) and every module that handles messages.

Why it exists: the transport has ONE on_message callback, but Chat, JoinSync
and C's chunk code all need to receive messages. The Router owns that one
callback and hands each message to whoever registered for its type.

    router = Router(my_id, transport)
    router.register(MsgType.CHAT, handler)       # handler(addr, msg)
    router.send(addr, MsgType.CHAT, {"text": "hi"})

Several handlers may register for the same type (all are called).
"""
import logging
import threading
from collections import defaultdict

from messages import decode, encode

log = logging.getLogger("router")


class Router:
    def __init__(self, my_id, transport):
        self.my_id = my_id
        self.transport = transport
        self._handlers = defaultdict(list)
        self._lock = threading.Lock()
        transport.on_message(self._on_raw)

    def register(self, msg_type, handler):
        with self._lock:
            self._handlers[msg_type].append(handler)

    def send(self, addr, msg_type, payload=None, blob=b""):
        try:
            self.transport.send(addr, encode(msg_type, self.my_id, payload, blob))
        except Exception:
            log.exception("send failed to %s", addr)

    def _on_raw(self, addr, data):
        try:
            msg = decode(data)
        except ValueError:
            return                      # garbage packet: ignore
        if msg.sender == self.my_id:
            return
        with self._lock:
            handlers = list(self._handlers.get(msg.type, ()))
        for handler in handlers:
            try:
                handler(addr, msg)
            except Exception:
                log.exception("handler failed for type 0x%02x", msg.type)
