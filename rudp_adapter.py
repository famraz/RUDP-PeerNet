"""
RUDPTransport: connects Member A's RUDPSocket to Member B's modules.

B's modules expect a transport with:
    send(addr, data)              (must return immediately)
    on_message(cb)                cb(addr, data)   (called as messages arrive)
    local_addr
A's RUDPSocket instead has:
    send(addr, data, stream)      BLOCKS until the peer ACKs (raises on failure)
    recv(timeout)                 pull-style, returns (addr, stream, message)

What this adapter adds:
  1. A receive thread that turns recv() into the on_message callback.
  2. Non-blocking send(): messages go into a queue per (peer, stream) and a small
     worker thread calls A's blocking send(). One dead or slow peer therefore
     can never stall chat or transfers to the OTHER peers. Order within one
     (peer, stream) is preserved.
  3. Stream choice (spec: 0 = control, 1 = chat, 2+ = transfers):
        CHAT, CHAT_NACK, PRIVATE_MSG                -> stream 1
        chunk messages                              -> streams 2..5 (by chunk index),
                                                       so parallel chunks do not block
                                                       each other
        everything else (catalog, HAVE_CHUNK, ...)  -> stream 0
  4. Failure reporting: if A's send() gives up (ConnectionError/TimeoutError),
     pending messages for that (peer, stream) are discarded and
     on_send_failed(addr) is called.
"""
import logging
import queue
import threading
from collections import Counter

import config
from messages import MsgType, peek

log = logging.getLogger("rudp_adapter")

_CHAT_TYPES = {MsgType.CHAT, MsgType.CHAT_NACK, MsgType.PRIVATE_MSG}
_TRANSFER_TYPES = {MsgType.STORE_CHUNK, MsgType.STORE_OK, MsgType.CHUNK_REQUEST,
                   MsgType.CHUNK_DATA, MsgType.CHUNK_ERROR, MsgType.REPLICATE_REQUEST}


def stream_for(data):
    """Pick the RUDP stream id for an encoded B message."""
    if len(data) < 2:
        return config.STREAM_CONTROL
    mtype = data[1]                      # byte 1 of messages.py's header is the type
    if mtype in _CHAT_TYPES:
        return config.STREAM_CHAT
    if mtype in _TRANSFER_TYPES:
        idx = 0
        try:
            idx = int(peek(data)[1].get("idx", 0))
        except (ValueError, TypeError):
            pass
        return config.STREAM_TRANSFER_BASE + idx % config.TRANSFER_STREAMS
    return config.STREAM_CONTROL


class RUDPTransport:
    def __init__(self, rudp_socket, send_timeout=config.SEND_TIMEOUT, on_send_failed=None):
        self.rudp = rudp_socket
        self.local_addr = rudp_socket.addr
        self.on_send_failed = on_send_failed
        self.stats = Counter()
        self._send_timeout = send_timeout
        self._cb = None
        self._rx_thread = None
        self._workers = {}               # (addr, stream) -> queue.Queue
        self._lock = threading.Lock()
        self._stop = threading.Event()

    # ---- interface used by Router ------------------------------------------
    def on_message(self, cb):
        self._cb = cb
        if self._rx_thread is None:
            self._rx_thread = threading.Thread(target=self._rx_loop, daemon=True,
                                               name="rudp-rx-adapter")
            self._rx_thread.start()

    def send(self, addr, data):
        """Queue `data` for `addr`; returns immediately."""
        key = (tuple(addr), stream_for(data))
        with self._lock:
            q = self._workers.get(key)
            if q is None:
                q = queue.Queue(maxsize=config.SEND_QUEUE_LIMIT)
                self._workers[key] = q
                threading.Thread(target=self._worker, args=(key, q), daemon=True,
                                 name="rudp-send-%s-%d" % (key[0][1], key[1])).start()
            try:
                q.put_nowait(data)
            except queue.Full:
                self.stats["send_queue_full"] += 1

    def close(self):
        self._stop.set()

    # ---- internals ---------------------------------------------------------
    def _rx_loop(self):
        while not self._stop.is_set():
            try:
                addr, _stream, msg = self.rudp.recv(timeout=0.2)
            except queue.Empty:
                continue
            self.stats["received"] += 1
            cb = self._cb
            if cb:
                try:
                    cb(addr, msg)
                except Exception:
                    log.exception("message callback failed")

    def _worker(self, key, q):
        addr, stream = key
        while not self._stop.is_set():
            try:
                data = q.get(timeout=config.SEND_WORKER_IDLE)
            except queue.Empty:
                with self._lock:
                    if q.empty():        # nothing pending: let this thread exit
                        self._workers.pop(key, None)
                        return
                continue
            try:
                self.rudp.send(addr, data, stream=stream, timeout=self._send_timeout)
                self.stats["sent"] += 1
            except (ConnectionError, TimeoutError) as exc:
                self.stats["send_failed"] += 1
                dropped = 0
                while True:              # discard what is queued for the dead peer
                    try:
                        q.get_nowait()
                        dropped += 1
                    except queue.Empty:
                        break
                log.warning("send to %s stream %d failed (%s); dropped %d queued",
                            addr, stream, exc, dropped)
                if self.on_send_failed:
                    try:
                        self.on_send_failed(addr)
                    except Exception:
                        log.exception("on_send_failed callback failed")
            except Exception:
                log.exception("unexpected send error")
