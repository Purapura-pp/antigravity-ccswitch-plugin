#!/usr/bin/env python3
"""
Persistent Append-Only Rotating JSONL Audit Logger for `antigravity-ccswitch-plugin`.

Records structured, secret-free diagnostic events across MCP server restarts:
  - `BREAKER`: Circuit breaker transitions (`CLOSED -> OPEN`, `OPEN -> HALF_OPEN`,
    `HALF_OPEN -> CLOSED`, `QUALITY_DEGRADED`, manual resets) with full sliding-window samples;
  - `FAULT`: Channel HTTP/SSE faults, `PAYLOAD_FATAL` aborts, and `heavy_cot_deadline_exceeded`
    zero-penalty exemptions;
  - `SELF_HEAL`: Automatic wire/dialect adaptations (`"ultra" -> "max"`, `/responses -> /chat`,
    `stream_options` stripping, overload failover);
  - `ESCALATION`: Unidirectional Rank 10 -> 60 ticket handovers;
  - `CALL_OK` / `PROBE`: Completed SSE requests and `G0` availability pings with TTFT, total
    duration, KV cache hit ratio, and CoT load.
"""

from collections import deque
import datetime
import json
import os
import tempfile
import threading
import time
from typing import Any, Deque, Dict, List, Literal, Optional

AuditCategory = Literal["BREAKER", "FAULT", "SELF_HEAL", "ESCALATION", "CALL_OK", "PROBE"]


def resolve_default_audit_log_path(data_dir: Optional[str] = None) -> str:
    explicit = os.environ.get("CCSWITCH_AUDIT_LOG_FILE", "").strip()
    if explicit and "${" not in explicit:
        return explicit
    if data_dir:
        return os.path.join(data_dir, "logs", "ccswitch_audit.jsonl")
    home_dir = os.path.expanduser("~")
    candidate_dir = os.path.join(home_dir, ".gemini", "ccswitch_logs")
    try:
        os.makedirs(candidate_dir, exist_ok=True)
        return os.path.join(candidate_dir, "ccswitch_audit.jsonl")
    except OSError:
        return os.path.join(tempfile.gettempdir(), "antigravity_ccswitch_audit.jsonl")


class RotatingJsonlAuditLogger:
    """
    Thread-safe append-only JSONL audit logger with automatic size rotation
    (default 5 MB x 2 backups) and in-memory ring buffer seeded from disk on startup.
    """

    def __init__(
        self,
        log_path: str,
        *,
        max_bytes: int = 5 * 1024 * 1024,
        backup_count: int = 2,
        ring_size: int = 120,
    ) -> None:
        self._log_path = log_path
        self._max_bytes = max(64 * 1024, int(max_bytes))
        self._backup_count = max(1, int(backup_count))
        self._lock = threading.Lock()
        self._ring: Deque[Dict[str, Any]] = deque(maxlen=max(20, int(ring_size)))
        self._disk_seeded = False

    @property
    def log_path(self) -> str:
        return self._log_path

    def _seed_from_disk_unlocked(self) -> None:
        if self._disk_seeded:
            return
        self._disk_seeded = True
        if not os.path.isfile(self._log_path):
            return
        try:
            with open(self._log_path, "rb") as f:
                f.seek(0, os.SEEK_END)
                size = f.tell()
                # Read last ~192 KB from disk to populate recent history quickly
                read_bytes = min(size, 196_608)
                f.seek(max(0, size - read_bytes), os.SEEK_SET)
                chunk = f.read().decode("utf-8", errors="replace")
            lines = chunk.splitlines()
            if size > read_bytes and lines:
                lines = lines[1:]  # Drop potentially partial leading line
            for ln in lines[-self._ring.maxlen :]:  # type: ignore[index]
                s = ln.strip()
                if not s:
                    continue
                try:
                    obj = json.loads(s)
                    if isinstance(obj, dict) and "ts" in obj:
                        self._ring.append(obj)
                except Exception:
                    continue
        except OSError:
            pass

    def _rotate_if_needed_unlocked(self) -> None:
        try:
            if not os.path.isfile(self._log_path):
                return
            if os.path.getsize(self._log_path) < self._max_bytes:
                return
            for idx in range(self._backup_count, 0, -1):
                src = self._log_path if idx == 1 else f"{self._log_path}.{idx - 1}"
                dst = f"{self._log_path}.{idx}"
                if os.path.exists(src):
                    os.replace(src, dst)
        except OSError:
            pass

    def record(
        self,
        *,
        category: AuditCategory,
        event_type: str,
        summary: str,
        channel: str = "",
        task_id: str = "",
        details: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        now = time.time()
        local_dt = datetime.datetime.fromtimestamp(now)
        safe_details: Dict[str, Any] = {}
        if isinstance(details, dict):
            for k, v in details.items():
                # Defensive guard: never log secret-like keys even if accidentally passed
                if any(sec in str(k).lower() for sec in ("api_key", "token", "secret", "authorization", "password")):
                    if "tokens" not in str(k).lower() and "first_token" not in str(k).lower():
                        continue
                safe_details[str(k)] = v

        entry: Dict[str, Any] = {
            "ts": round(now, 3),
            "time_local": local_dt.strftime("%Y-%m-%d %H:%M:%S"),
            "pid": os.getpid(),
            "category": category,
            "event_type": event_type,
            "channel": channel,
            "task_id": task_id,
            "summary": (summary or "")[:360],
            "details": safe_details,
        }

        line = json.dumps(entry, ensure_ascii=False) + "\n"
        with self._lock:
            self._seed_from_disk_unlocked()
            self._ring.append(entry)
            try:
                parent = os.path.dirname(self._log_path)
                if parent:
                    os.makedirs(parent, exist_ok=True)
                self._rotate_if_needed_unlocked()
                with open(self._log_path, "a", encoding="utf-8") as f:
                    f.write(line)
            except OSError:
                pass
        return entry

    def tail_recent(self, limit: int = 80) -> List[Dict[str, Any]]:
        cap = max(1, min(200, int(limit or 80)))
        with self._lock:
            self._seed_from_disk_unlocked()
            items = list(self._ring)
        # Return newest first for UI display
        items.reverse()
        return items[:cap]

    def total_buffered(self) -> int:
        with self._lock:
            self._seed_from_disk_unlocked()
            return len(self._ring)

    def clear_log(self) -> None:
        with self._lock:
            self._disk_seeded = True
            self._ring.clear()
            for suffix in ("", *[f".{i}" for i in range(1, self._backup_count + 1)]):
                p = f"{self._log_path}{suffix}"
                try:
                    if os.path.exists(p):
                        os.remove(p)
                except OSError:
                    pass
