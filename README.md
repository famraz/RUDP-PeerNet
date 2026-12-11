# CN Project: P2P group chat and file sharing over UDP (A + B + C, integrated)

Python 3.10 or newer. Standard library only: nothing to install.

## 1. Files

```
rudp.py             A   reliable UDP (sliding window, ACKs, retransmission, streams)
rudp_adapter.py     B   connects A's socket to the Router (non-blocking sends, stream choice)
router.py           B   sends each incoming message to the module that handles its type
membership.py       B   Module 1: heartbeats, peer table, join / leave / crash detection
chat.py             B   Module 2: ordered group chat, NACK repair, duplicate removal
join_sync.py        B   Module 5: catalog request + a new peer takes over its chunk share
channels.py         B   plain-UDP discovery channel (broadcast or localhost mode)
messages.py         B+C message format used inside RUDP payloads
config.py           all shared constants
storage.py          C   chunking, hashing, placement (rendezvous hashing), disk chunk store
storage_bridge.py   C   share / serve / download chunks over the Router, shared catalog
demo_cli.py         interactive peer (run it in several terminals)
scale_test.py       one-command end-to-end test with N real peers
test_integrated.py  full-stack tests (A + B + C)     test_member_b.py  B's modules
test_step1/2/3.py, transfer.py, peer_runner.py, dashboard_demo.py   C's earlier standalone phase
mock_c.py, fake_net.py                                           stand-ins used by B's tests
```

## 2. Run the checks (in this order)

Open a terminal in this folder (Windows: cmd or PowerShell; use `py` if `python` is not found).

```
python test_integrated.py          # about 25 s, 4 tests: join takes chunks, multi-source download, failover, chat after crash
python test_member_b.py            # about 15 s, 4 tests on B's modules
python scale_test.py               # about 30 s, 10 real peers, the whole scenario, 11 checks
python scale_test.py --peers 50    # about 2.5 min, 50 real peers (needs about 1.5 GB free RAM)
```
Success looks like `ALL ... PASSED` and `11/11 checks passed`. If Windows asks to allow Python through the firewall, allow it (local traffic only).

## 3. Run the interactive demo (what you show live)

Open 4 terminals in this folder and start one peer in each:

```
python demo_cli.py --name alice --port 6001
python demo_cli.py --name bob   --port 6002
python demo_cli.py --name carol --port 6003
python demo_cli.py --name dave  --port 6004
```

| Command | What it does |
|---|---|
| plain text | Chat to everyone |
| `/peers` | List alive peers |
| `/share <path> [R]` | Split a file into 256 KB chunks, store each on R peers (default 2) |
| `/files` | List files in the catalog |
| `/get <id prefix>` | Download from several peers, verify every chunk and the final file |
| `/stats` | Chat counters, local chunk count, RUDP retransmissions |
| `/quit` | Leave gracefully (Ctrl+C also works) |

Live script:
1. Start 4 peers. On alice: `/share` a file of at least 2 MB, then share a second one on bob.
2. Start a 5th terminal (`--name erin --port 6005`). Its line `* join sync: {... 'fetched': N ...}` shows it took over its chunk share.
3. On erin: `/files`, then `/get <id>`. Chunks arrive from different peers and the hash verifies.
4. Start another `/get` and close one source's terminal window while it runs. The download still completes.
5. Type chat messages throughout; they keep arriving.

Several laptops on one network: add `--mode broadcast --host 0.0.0.0` on each (and `--known <ip>` if the Wi-Fi blocks broadcast).

## 4. How many peers

- One machine (localhost mode): up to `DISCOVERY_PORT_SPAN` peers, now 60 in `config.py`. It was 10, which made the 11th peer fail with "no free discovery port". Raise it if you need more than 60 on one machine.
- Several machines (broadcast mode): no such limit; the limit is your network.
- Tested: 10 and 50 real peers on one machine, all checks passed (see `scale_test.py`).

## 5. Known open items

1. The sharing peer keeps all chunks and a downloader keeps every chunk it fetches, so a single peer can hold a complete file. The project asks that no single peer does. Team decision needed.
2. Failover to another replica takes about 6 s (`chunk_timeout=6.0` in `storage_bridge.py`); lower it for faster switching.
3. Not implemented: REPLICATE_REQUEST (re-replication) and PRIVATE_MSG (both optional).
4. A's RUDP: after `send()` gives up on a dead peer, that channel stays stuck if the peer returns. A restarted peer should use a new port.
5. Heartbeats use the shared message format on a plain UDP socket, not A's 25-byte header. Document this in the protocol spec.
6. Still to write for submission: protocol specification, flow diagrams, measured graphs.
