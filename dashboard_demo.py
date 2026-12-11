"""Live terminal visualizer for Step 1-3 storage, parallel transfer, and crash failover."""
import os
import shutil
import sys
import tempfile
import threading
import time
from pathlib import Path
from typing import Dict, List, Optional

from rudp import RUDPSocket
from storage import (
    DEFAULT_CHUNK_SIZE,
    LocalChunkStore,
    assign_replicas,
    build_manifest,
    read_chunk_from_file,
)
from transfer import StorageNode

# ANSI color codes (works in Windows Terminal, PowerShell 7+, and Linux/macOS)
RESET = "\033[0m"
BOLD = "\033[1m"
DIM = "\033[2m"
GREEN = "\033[92m"
CYAN = "\033[96m"
YELLOW = "\033[93m"
MAGENTA = "\033[95m"
RED = "\033[91m"
WHITE = "\033[97m"

PEER_COLORS = {
    1: CYAN,
    2: GREEN,
    3: YELLOW,
    4: MAGENTA,
}


def enable_ansi_on_windows() -> None:
    if os.name == "nt":
        try:
            import ctypes
            kernel32 = ctypes.windll.kernel32
            handle = kernel32.GetStdHandle(-11)  # STD_OUTPUT_HANDLE
            mode = ctypes.c_ulong()
            if kernel32.GetConsoleMode(handle, ctypes.byref(mode)):
                kernel32.SetConsoleMode(handle, mode.value | 0x0004)  # ENABLE_VIRTUAL_TERMINAL_PROCESSING
        except Exception:
            pass


class LiveTransferDashboard:
    """Thread-safe ANSI terminal dashboard for chunk downloads and failover events."""

    def __init__(
        self,
        file_name: str,
        file_id: str,
        num_chunks: int,
        peer_ids: List[int],
        downloader_id: int,
        placements: Dict[int, List[int]],
    ):
        self.file_name = file_name
        self.file_id = file_id
        self.num_chunks = num_chunks
        self.peer_ids = peer_ids
        self.downloader_id = downloader_id
        self.placements = placements

        self._lock = threading.Lock()
        self.chunk_sources: Dict[int, Optional[int]] = {i: None for i in range(num_chunks)}
        self.peer_status: Dict[int, str] = {pid: "ONLINE" for pid in peer_ids}
        self.events: List[str] = ["Initialized chunks, SHA-256 manifest, and R>=2 replica map"]
        self.status_banner = "DOWNLOADING"
        self.final_msg = ""
        self.start_time = time.time()
        self._last_lines = 0

    def log_event(self, text: str) -> None:
        ts = time.strftime("%H:%M:%S")
        with self._lock:
            self.events.append(f"[{ts}] {text}")
            self.events = self.events[-6:]

    def mark_chunk_done(self, chunk_idx: int, src_pid: int, done_count: int, total: int) -> None:
        with self._lock:
            self.chunk_sources[chunk_idx] = src_pid
            self.events.append(
                f"[{time.strftime('%H:%M:%S')}] Chunk {chunk_idx} -> Peer {src_pid} ({done_count}/{total})"
            )
            self.events = self.events[-6:]

    def mark_peer_crashed(self, pid: int) -> None:
        with self._lock:
            self.peer_status[pid] = "CRASHED"
            self.status_banner = f"FAILOVER ACTIVE (Peer {pid} down)"
            self.events.append(
                f"[{time.strftime('%H:%M:%S')}] CRASH: Peer {pid} terminated! Failover to backup replicas."
            )
            self.events = self.events[-6:]

    def set_complete(self, ok: bool, msg: str) -> None:
        with self._lock:
            self.status_banner = "VERIFIED & COMPLETE" if ok else "FAILED"
            self.final_msg = msg
            self.events.append(f"[{time.strftime('%H:%M:%S')}] {msg}")
            self.events = self.events[-6:]

    def render(self) -> None:
        with self._lock:
            elapsed = time.time() - self.start_time
            done = sum(1 for v in self.chunk_sources.values() if v is not None)
            pct = (done / self.num_chunks * 100.0) if self.num_chunks else 100.0

            bar_len = 30
            filled = int(round(bar_len * done / max(1, self.num_chunks)))
            bar = f"{GREEN}{'#' * filled}{DIM}{'-' * (bar_len - filled)}{RESET}"

            # Build chunk block strip
            blocks = []
            for idx in range(self.num_chunks):
                src = self.chunk_sources[idx]
                if src is None:
                    blocks.append(f"{DIM}[{idx:02d}:..]{RESET}")
                else:
                    col = PEER_COLORS.get(src, WHITE)
                    blocks.append(f"{col}{BOLD}[{idx:02d}:P{src}]{RESET}")

            # Peer summary line
            peer_parts = []
            for pid in self.peer_ids:
                col = PEER_COLORS.get(pid, WHITE)
                count = sum(1 for s in self.chunk_sources.values() if s == pid)
                role = " (YOU)" if pid == self.downloader_id else ""
                if self.peer_status.get(pid) == "CRASHED":
                    st = f"{RED}{BOLD}DEAD{RESET}"
                else:
                    st = f"{GREEN}UP{RESET}"
                peer_parts.append(f"{col}Peer {pid}{role}{RESET}[{st}]: {count} chunks")

            banner_col = (
                GREEN if "COMPLETE" in self.status_banner
                else YELLOW if "FAILOVER" in self.status_banner
                else RED if "FAILED" in self.status_banner
                else CYAN
            )

            lines = [
                f"{BOLD}======================================================================{RESET}",
                f"{BOLD}  P2P STORAGE & TRANSFER LIVE MONITOR{RESET}   Status: {banner_col}{BOLD}{self.status_banner}{RESET}",
                f"{BOLD}======================================================================{RESET}",
                f"  File: {WHITE}{self.file_name}{RESET}  |  ID: {DIM}{self.file_id[:12]}...{RESET}  |  Time: {elapsed:.1f}s",
                f"  Progress: [{bar}] {BOLD}{done}/{self.num_chunks} ({pct:.0f}%){RESET}",
                "",
                f"  {BOLD}Chunks (R>=2 replicas):{RESET}",
                "  " + " ".join(blocks),
                "",
                f"  {BOLD}Peers:{RESET}",
                "  " + "  |  ".join(peer_parts),
                "",
                f"  {BOLD}Recent Activity:{RESET}",
            ]
            for ev in self.events:
                lines.append(f"    {ev}")
            if self.final_msg:
                lines.append("")
                lines.append(f"  {BOLD}Result:{RESET} {self.final_msg}")
            lines.append(f"{BOLD}======================================================================{RESET}")

            frame = "\n".join(lines)

        # Move cursor up to overwrite previous frame cleanly
        if self._last_lines > 0:
            sys.stdout.write(f"\033[{self._last_lines}F")
        for line in frame.split("\n"):
            sys.stdout.write("\033[2K" + line + "\n")
        sys.stdout.flush()
        self._last_lines = len(lines)


def run_visual_demo(simulate_crash: bool = True) -> None:
    enable_ansi_on_windows()
    tmp = Path(tempfile.mkdtemp(prefix="p2p_dash_"))
    nodes: List[StorageNode] = []
    socks: List[RUDPSocket] = []
    stop_ui = threading.Event()

    try:
        src_file = tmp / "dataset_2_5mb.bin"
        src_file.write_bytes(os.urandom(int(2.5 * 1024 * 1024)))
        manifest = build_manifest(src_file, chunk_size=DEFAULT_CHUNK_SIZE)

        peer_ids = [1, 2, 3, 4]
        downloader_id = 4
        placements = assign_replicas(
            manifest["file_id"], manifest["num_chunks"], peer_ids, replication=2
        )

        addr_map = {}
        stores = {}
        for pid in peer_ids:
            sock = RUDPSocket(port=0, host="127.0.0.1", peer_id=pid)
            socks.append(sock)
            addr_map[pid] = sock.addr
            stores[pid] = LocalChunkStore(tmp / "stores", pid)

        for idx, holders in placements.items():
            raw = read_chunk_from_file(src_file, idx, manifest["chunk_size"])
            for h in holders:
                stores[h].put_chunk(manifest["file_id"], idx, raw, manifest["chunk_hashes"][idx])

        for pid in peer_ids:
            node = StorageNode(
                rudp_sock=socks[pid - 1],
                peer_id=pid,
                store=stores[pid],
                peer_addr_lookup=lambda target_id, m=addr_map: m.get(target_id),
            )
            node.start_standalone_rx()
            nodes.append(node)

        dash = LiveTransferDashboard(
            file_name=src_file.name,
            file_id=manifest["file_id"],
            num_chunks=manifest["num_chunks"],
            peer_ids=peer_ids,
            downloader_id=downloader_id,
            placements=placements,
        )

        def ui_loop():
            while not stop_ui.is_set():
                dash.render()
                time.sleep(0.08)
            dash.render()

        ui_thread = threading.Thread(target=ui_loop, daemon=True)
        ui_thread.start()

        victim_pid = 1
        if simulate_crash:
            def crash_worker():
                time.sleep(0.12)
                nodes[victim_pid - 1].stop_standalone_rx()
                socks[victim_pid - 1].close()
                dash.mark_peer_crashed(victim_pid)

            threading.Thread(target=crash_worker, daemon=True).start()

        out_file = tmp / "peer4_assembled.bin"
        ok, msg, _ = nodes[downloader_id - 1].download_file_parallel(
            manifest=manifest,
            chunk_locations=placements,
            out_path=str(out_file),
            max_workers=3,
            max_attempts_per_chunk=6,
            on_chunk_done=lambda c_idx, src_pid, done, total: dash.mark_chunk_done(
                c_idx, src_pid, done, total
            ),
        )
        dash.set_complete(ok, msg)
    finally:
        stop_ui.set()
        time.sleep(0.15)
        for n in nodes:
            try:
                n.stop_standalone_rx()
            except Exception:
                pass
        for s in socks:
            try:
                s.close()
            except Exception:
                pass
        shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    no_crash = "--no-crash" in sys.argv
    run_visual_demo(simulate_crash=not no_crash)