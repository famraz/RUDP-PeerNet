"""
Shared constants. EVERY module imports numbers from here; nobody hard-codes them.
(Proposal: all three members use this one file.)
"""

# ---- Module 1: discovery / membership --------------------------------------
DISCOVERY_PORT = 50000          # UDP port everyone broadcasts heartbeats on
DISCOVERY_PORT_SPAN = 60        # "localhost mode" only: max peers on ONE machine (ports 50000..50059)
BROADCAST_ADDR = "255.255.255.255"
HEARTBEAT_INTERVAL = 1.0        # seconds between heartbeats
PEER_TIMEOUT = 3.5              # silent this long => peer is considered crashed
LEAVE_REPEATS = 3               # LEAVE is unreliable, so we send it a few times

# ---- Placement (owned by C, needed by Module 5) -----------------------------
REPLICATION_FACTOR = 2          # R: every chunk lives on at least 2 peers

# ---- Module 2: group chat ---------------------------------------------------
CHAT_HISTORY_LIMIT = 1000       # messages a sender keeps for retransmission
CHAT_REPLAY_LAST = 100          # a late joiner asks for at most this many old msgs
CHAT_MAX_NACK_SEQS = 200        # max messages requested / retransmitted per NACK
CHAT_HOLDBACK_LIMIT = 5000      # max out-of-order messages buffered per sender
NACK_MIN_INTERVAL = 0.2         # don't NACK the same sender more often than this
NACK_RETRY_INTERVAL = 0.6       # re-NACK a gap that is still open after this long

# ---- Module 5: join sync ----------------------------------------------------
CATALOG_TIMEOUT = 3.0           # wait this long for a CATALOG_REPLY
CATALOG_ATTEMPTS = 5            # try up to this many peers
CHUNK_FETCH_TIMEOUT = 3.0       # (mock chunk client) wait per attempt
CHUNK_FETCH_ATTEMPTS = 3
FETCH_WORKERS = 4               # parallel chunk fetches while joining

# ---- Transport integration (A's RUDP) ---------------------------------------
STREAM_CONTROL = 0              # catalog, HAVE_CHUNK, join messages
STREAM_CHAT = 1                 # CHAT, CHAT_NACK, PRIVATE_MSG
STREAM_TRANSFER_BASE = 2        # chunk messages use streams 2..(2+TRANSFER_STREAMS-1)
TRANSFER_STREAMS = 4            # so parallel chunk transfers don't block each other
SEND_QUEUE_LIMIT = 2000         # per (peer, stream) outgoing queue; extra is dropped
SEND_TIMEOUT = 30.0             # passed to RUDPSocket.send(timeout=...)
SEND_WORKER_IDLE = 5.0          # idle sender threads exit after this long
