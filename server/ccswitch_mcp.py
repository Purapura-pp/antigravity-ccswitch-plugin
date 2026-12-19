#!/usr/bin/env python3
"""
CC Switch Local Router, 5-Whitelist Unidirectional Escalation Engine (Rank 10 - Rank 60),
4-Layer KV Prefix-Cache Gearbox, Codex Toolchain & Live Native MCP Apps Server (v1.5.0).

Zero-dependency (pure Python stdlib) multithreaded Model Context Protocol (MCP) server
with bundled Native MCP App UIs (`ui://ccswitch/monitor.html` & `ui://ccswitch/card.html`)
for real-time telemetry of the 5 whitelisted external channels (`deepseek-v4-flash`,
`gpt-6.2-sol`, `gpt-6-astra`, `gpt-6.2-astra`, `gpt-6.3-astra`), host Rank 20 / Rank 60
takeovers, two-stage semantic SSE TTFT, sliding-window circuit breakers, KV cache hit
ratios, and USD savings.
"""

import concurrent.futures
import fnmatch
import glob
import hashlib
import json
import os
import pathlib
import re
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from typing import Any, Callable, Dict, List, Optional, Tuple

SERVER_DIR = os.path.dirname(os.path.abspath(__file__))
if SERVER_DIR not in sys.path:
    sys.path.insert(0, SERVER_DIR)

from audit_logger import RotatingJsonlAuditLogger, resolve_default_audit_log_path  # noqa: E402
from circuit_router import UnidirectionalRouter  # noqa: E402
from deepseek_scheduler import (  # noqa: E402
    ALL_FROZEN_TOOL_NAMES,
    CorpusSnapshotManager,
    FROZEN_TOOLS_HASH,
    FROZEN_WORKER_TOOLS,
    GearDecision,
    PREWARM_DEFAULT_MIN_TOKENS,
    TaskProfile,
    WarmPoolRegistry,
    extract_kv_telemetry,
    inspect_billing_window,
    route_reasoning_gear,
    run_master_worker_ticket,
    should_compact_baseline,
)
from sse_client import (  # noqa: E402
    ChannelProfileStore,
    SPEC_BY_CANONICAL,
    WHITELIST_ACCEPTED_INPUT_IDS,
    WHITELIST_CANONICAL_IDS,
    WHITELIST_SPECS,
    WhitelistValidationError,
    call_whitelist_sse,
    resolve_whitelist_model,
)

SERVER_VERSION = "1.5.0"
DEFAULT_BASE_URL = os.environ.get("CCSWITCH_BASE_URL", "http://127.0.0.1:15721/v1").rstrip("/")
DEFAULT_API_KEY = os.environ.get("CCSWITCH_API_KEY", "PROXY_MANAGED")
SUPPORTED_PROTOCOLS = {"2024-11-05", "2025-03-26", "2025-06-18"}

PLUGIN_ROOT = os.path.dirname(SERVER_DIR)
MONITOR_UI_URI = "ui://ccswitch/monitor.html"
CARD_UI_URI = "ui://ccswitch/card.html"
MONITOR_HTML_PATH = os.environ.get(
    "CCSWITCH_MONITOR_HTML",
    os.path.join(PLUGIN_ROOT, "ui", "monitor.html"),
)
CARD_HTML_PATH = os.environ.get(
    "CCSWITCH_CARD_HTML",
    os.path.join(PLUGIN_ROOT, "ui", "card.html"),
)


def _resolve_data_dir() -> Optional[str]:
    for arg in sys.argv[1:]:
        if arg.startswith("--data-dir="):
            d_val = arg.split("=", 1)[1].strip()
            if d_val and "${" not in d_val:
                return d_val
    pdata = os.environ.get("PLUGIN_DATA", "").strip()
    if pdata and "${" not in pdata:
        return pdata
    return None


def _resolve_state_file_path() -> str:
    explicit = os.environ.get("CCSWITCH_STATE_FILE", "").strip()
    if explicit and "${" not in explicit:
        return explicit
    d_dir = _resolve_data_dir()
    if d_dir:
        return os.path.join(d_dir, "ccswitch_live_state.json")
    return os.path.join(tempfile.gettempdir(), "antigravity_ccswitch_live_state.json")


def _resolve_runtime_ledger_paths() -> List[str]:
    paths: List[str] = []
    explicit = os.environ.get("CCSWITCH_RUNTIME_STATE_FILE", "").strip()
    if explicit and "${" not in explicit:
        paths.append(explicit)
    d_dir = _resolve_data_dir()
    if d_dir:
        paths.append(os.path.join(d_dir, "ccswitch_runtime_state.json"))
    # PRD Section 6.2 path (`~/.gemini/ccswitch_runtime_state.json`) + temp mirror
    home_gemini = os.path.join(os.path.expanduser("~"), ".gemini", "ccswitch_runtime_state.json")
    paths.append(home_gemini)
    paths.append(os.path.join(tempfile.gettempdir(), "antigravity_ccswitch_runtime_state.json"))
    # Deduplicate preserving order
    dedup: List[str] = []
    for p in paths:
        if p not in dedup:
            dedup.append(p)
    return dedup


STATE_FILE_PATH = _resolve_state_file_path()
RUNTIME_LEDGER_PATHS = _resolve_runtime_ledger_paths()
AUDIT_LOG_PATH = resolve_default_audit_log_path(_resolve_data_dir())
AUDIT_LOGGER = RotatingJsonlAuditLogger(AUDIT_LOG_PATH)

_NO_PROXY_OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))

IGNORED_DIRS = {
    ".git",
    "node_modules",
    "__pycache__",
    ".venv",
    "venv",
    "dist",
    "build",
    "target",
    ".next",
    ".idea",
    ".vscode",
}

SENSITIVE_FILE_PATTERNS = (
    ".env",
    ".env.*",
    "*.pem",
    "*.key",
    "*.p12",
    "*.pfx",
    "id_rsa*",
    "id_ed25519*",
    "*credentials*.json",
    "*secret*",
)

PROFILE_STORE = ChannelProfileStore()
ROUTER = UnidirectionalRouter()
WARM_REGISTRY = WarmPoolRegistry(ttl_seconds=300.0)


def _on_breaker_transition(ev: Dict[str, Any]) -> None:
    ch = str(ev.get("channel") or "")
    prev_s = str(ev.get("prev_state") or "")
    new_s = str(ev.get("new_state") or "")
    reason = str(ev.get("reason") or "")
    cd = float(ev.get("cooldown_s") or 0.0)
    err_pct = round(float(ev.get("weighted_error_rate") or 0.0) * 100.0, 1)
    samples = ev.get("window_samples") or []
    sample_txt = ", ".join(
        ("OK" if float(s.get("weight") or 0) == 0 else f"{s.get('code')}({s.get('weight')})")
        for s in samples[-6:]
    )
    if new_s == "OPEN":
        msg = (
            f"⚡ [{ch}] 熔断触发 {prev_s} -> OPEN (冷却 {cd:.0f}s | 原因: {reason} | "
            f"滑窗错误率={err_pct}% | 样本=[{sample_txt}])"
        )
    elif new_s == "HALF_OPEN":
        msg = f"🔍 [{ch}] 冷却期满 OPEN -> HALF_OPEN (放行单飞探路请求)"
    elif ch == "ALL_CHANNELS":
        msg = "🔄 手动重置全部五大白名单通道熔断器 -> CLOSED (HEALTHY)"
    else:
        msg = f"✅ [{ch}] 单飞探路成功 {prev_s} -> CLOSED (熔断解除，滑窗清零)"
    AUDIT_LOGGER.record(
        category="BREAKER",
        event_type="breaker_state_transition",
        channel=ch,
        summary=msg,
        details=ev,
    )


ROUTER.set_transition_callback(_on_breaker_transition)


def _is_sensitive_filename(filename: str) -> bool:
    low = filename.lower()
    if low.endswith((".example", ".sample", ".template")):
        return False
    for pat in SENSITIVE_FILE_PATTERNS:
        if fnmatch.fnmatch(low, pat):
            return True
    return False


CORPUS_MGR = CorpusSnapshotManager(IGNORED_DIRS, _is_sensitive_filename, warm_registry=WARM_REGISTRY)


def _is_pid_alive(pid: int) -> bool:
    if pid <= 0:
        return False
    if pid == os.getpid():
        return True
    if os.name == "nt":
        try:
            import ctypes
            PROCESS_QUERY_LIMITED_INFORMATION = 0x1000
            STILL_ACTIVE = 259
            handle = ctypes.windll.kernel32.OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, False, int(pid))
            if not handle:
                return False
            try:
                exit_code = ctypes.c_ulong()
                if ctypes.windll.kernel32.GetExitCodeProcess(handle, ctypes.byref(exit_code)):
                    return exit_code.value == STILL_ACTIVE
                return True
            finally:
                ctypes.windll.kernel32.CloseHandle(handle)
        except Exception:
            return True
    else:
        try:
            os.kill(pid, 0)
            return True
        except OSError:
            return False


def _path_to_file_uri(path_str: str) -> Optional[str]:
    try:
        return pathlib.Path(os.path.abspath(path_str)).as_uri()
    except Exception:
        return None


def _atomic_write_json(target_path: str, payload: Dict[str, Any]) -> bool:
    tmp_path = f"{target_path}.{os.getpid()}.{threading.get_ident()}.tmp"
    try:
        parent = os.path.dirname(target_path)
        if parent:
            os.makedirs(parent, exist_ok=True)
        with open(tmp_path, "w", encoding="utf-8") as f:
            json.dump(payload, f, ensure_ascii=False)
        os.replace(tmp_path, target_path)
        return True
    except Exception:
        try:
            if os.path.exists(tmp_path):
                os.remove(tmp_path)
        except OSError:
            pass
        return False


def _compute_whitelist_channel_cards(
    tasks_list: List[Dict[str, Any]],
    probe: Optional[Dict[str, Any]],
) -> List[Dict[str, Any]]:
    """
    Aggregates the 5 Whitelist Channel Cards for `ui/monitor.html`, `ui/card.html`, and `#ccswitch` Hook:
    - Real semantic `ttft_ms`, active effort badge (`ULTRA` / `MAX` / `HIGH` / `G2`),
    - `kv_hit_ratio`, `cot_load_ratio`, `weighted_error_rate` + breaker state badge,
    - `passive_escalation_rate` (`Esc %`), `saved_usd`,
    - 5 diagnostic capsules (`OPAQUE-COT`, `POOL-JITTER`, `COT-TRUNCATED`, `QUALITY-DEGRADED`, `ULTRA->MAX FALLBACK`).
    """
    breakers = ROUTER.snapshot_all_breakers()
    profiles = PROFILE_STORE.snapshot_dict()
    probe_map: Dict[str, Dict[str, Any]] = {}
    if isinstance(probe, dict):
        for item in probe.get("probe_details") or []:
            if isinstance(item, dict) and item.get("canonical_id"):
                probe_map[str(item["canonical_id"])] = item
            elif isinstance(item, dict) and item.get("id"):
                try:
                    sp = resolve_whitelist_model(str(item["id"]))
                    probe_map[sp.canonical_id] = item
                except WhitelistValidationError:
                    pass

    # Aggregate task telemetry per canonical model
    per_chan_stats: Dict[str, Dict[str, Any]] = {
        cid: {"hit": 0, "miss": 0, "cot": 0, "out": 0, "saved": 0.0, "cache_rep": False, "last_effort": "", "last_gear": ""}
        for cid in WHITELIST_CANONICAL_IDS
    }
    for t in tasks_list:
        raw_m = str(t.get("actual_model") or t.get("requested_model") or "")
        try:
            sp = resolve_whitelist_model(raw_m)
        except WhitelistValidationError:
            continue
        st = per_chan_stats[sp.canonical_id]
        kvt = t.get("kv_telemetry") if isinstance(t.get("kv_telemetry"), dict) else {}
        if kvt.get("cache_reported"):
            st["cache_rep"] = True
            st["hit"] += int(kvt.get("prompt_cache_hit_tokens") or 0)
            st["miss"] += int(kvt.get("prompt_cache_miss_tokens") or 0)
        st["cot"] += int(kvt.get("reasoning_tokens") or 0)
        st["out"] += int(kvt.get("total_output_tokens") or 0)
        st["saved"] += float(kvt.get("saved_usd") or 0.0)
        if not st["last_effort"] and kvt.get("effective_effort"):
            st["last_effort"] = str(kvt["effective_effort"])
        if not st["last_gear"] and t.get("gear"):
            st["last_gear"] = str(t["gear"])

    cards: List[Dict[str, Any]] = []
    for spec in WHITELIST_SPECS:
        cid = spec.canonical_id
        brk = breakers[cid]
        prof = profiles[cid]
        st = per_chan_stats[cid]
        p_info = probe_map.get(cid) or {}

        denom = st["hit"] + st["miss"]
        kv_ratio = round(st["hit"] / float(denom), 4) if (st["cache_rep"] and denom > 0) else None
        cot_ratio = round(min(1.0, st["cot"] / float(st["out"])), 4) if st["out"] > 0 else None

        if spec.family == "gpt_astra":
            effort_badge = "MAX (FALLBACK)" if prof.get("relay_rejects_ultra") else "ULTRA"
        elif spec.family == "gpt_sol":
            eff = (st["last_effort"] or "high").upper()
            effort_badge = eff
        else:
            g_lbl = (st["last_gear"] or "G2").upper()
            eff_lbl = (st["last_effort"] or "HIGH").upper()
            effort_badge = f"{g_lbl} · {eff_lbl}"

        badges: List[str] = []
        if prof.get("opaque_cot_stripped"):
            badges.append("OPAQUE-COT")
        if prof.get("non_sticky_key_pool"):
            badges.append("POOL-JITTER")
        if prof.get("cot_truncated_seen") or prof.get("cot_starved_on_ping"):
            badges.append("COT-TRUNCATED")
        if brk.get("quality_degraded"):
            badges.append("QUALITY-DEGRADED")
        if prof.get("relay_rejects_ultra"):
            badges.append("ULTRA->MAX FALLBACK")
        exempt_cnt = int(brk.get("exempted_heavy_cot_count") or 0)
        if exempt_cnt > 0:
            badges.append(f"COT-EXEMPT x{exempt_cnt}")

        ttft_ms = prof.get("last_ttft_ms")
        if ttft_ms is None and p_info.get("ttft_ms") is not None:
            ttft_ms = p_info.get("ttft_ms")
        elif ttft_ms is None and p_info.get("latency_ms") is not None and p_info.get("available"):
            ttft_ms = p_info.get("latency_ms")

        cards.append({
            "canonical_id": cid,
            "aliases": list(spec.aliases),
            "wire_model_slug": prof.get("wire_model_slug") or cid,
            "rank": spec.rank,
            "family": spec.family,
            "ttft_watchdog_s": spec.ttft_timeout_s,
            "chunk_idle_watchdog_s": spec.chunk_idle_timeout_s,
            "ttft_ms": ttft_ms,
            "probe_available": p_info.get("available"),
            "effort_badge": effort_badge,
            "breaker_state": brk["state"],
            "ui_state_badge": brk["ui_state_badge"],
            "cooldown_remaining_s": brk["cooldown_remaining_s"],
            "weighted_error_rate": brk["weighted_error_rate"],
            "passive_escalation_rate": brk["passive_escalation_rate"],
            "window_sample_count": brk.get("window_sample_count", 0),
            "consecutive_hard_errors": brk.get("consecutive_hard_errors", 0),
            "window_samples": brk.get("window_samples") or [],
            "trip_reason": brk.get("trip_reason") or "",
            "exempted_heavy_cot_count": exempt_cnt,
            "kv_hit_ratio": kv_ratio,
            "kv_hit_tokens": st["hit"],
            "kv_miss_tokens": st["miss"],
            "cot_load_ratio": cot_ratio,
            "reasoning_tokens": st["cot"],
            "output_tokens": st["out"],
            "saved_usd": round(st["saved"], 6),
            "diagnostic_badges": badges,
            "total_calls": brk["total_calls"],
            "total_tickets": brk["total_tickets"],
            "last_fault_code": brk["last_fault_code"],
            "last_fault_detail": brk.get("last_fault_detail") or "",
        })
    return cards


class LiveTaskTracker:
    MAX_TASKS = 40
    MAX_STEPS_PER_TASK = 60

    def __init__(self, state_path: str) -> None:
        self._state_path = state_path
        self._lock = threading.Lock()
        self._local_tasks: Dict[str, Dict[str, Any]] = {}
        self._last_channel_probe: Optional[Dict[str, Any]] = None

    def _load_disk_state_unlocked(self) -> Dict[str, Any]:
        if not os.path.exists(self._state_path):
            return {"tasks": {}, "channel_probe": None}
        try:
            with open(self._state_path, "r", encoding="utf-8", errors="replace") as f:
                data = json.load(f)
            if isinstance(data, dict):
                return data
        except Exception:
            pass
        return {"tasks": {}, "channel_probe": None}

    def _save_disk_state_unlocked(self, disk_data: Dict[str, Any]) -> None:
        tasks_map: Dict[str, Dict[str, Any]] = disk_data.get("tasks") or {}
        for tid, t in self._local_tasks.items():
            tasks_map[tid] = t

        now = time.time()
        for tid, t in list(tasks_map.items()):
            if t.get("status") == "running":
                owner_pid = int(t.get("pid") or 0)
                if owner_pid and owner_pid != os.getpid() and not _is_pid_alive(owner_pid):
                    t["status"] = "interrupted"
                    t["current_action"] = "所属服务进程已重启或退出"
                    t["finished_at"] = now

        ordered = sorted(tasks_map.values(), key=lambda x: float(x.get("started_at") or 0), reverse=True)
        trimmed = {item["task_id"]: item for item in ordered[: self.MAX_TASKS] if "task_id" in item}
        probe = self._last_channel_probe or disk_data.get("channel_probe")
        out_payload = {
            "tasks": trimmed,
            "channel_probe": probe,
            "updated_at": now,
        }
        _atomic_write_json(self._state_path, out_payload)

    def start_task(
        self,
        kind: str,
        title: str,
        requested_model: str,
        workspace_dir: Optional[str] = None,
        group_label: Optional[str] = None,
        permission_mode: Optional[str] = None,
        explicit_task_id: Optional[str] = None,
    ) -> str:
        now = time.time()
        with self._lock:
            if explicit_task_id and explicit_task_id in self._local_tasks:
                existing = self._local_tasks[explicit_task_id]
                existing["kind"] = kind
                existing["title"] = (title or "").strip()[:140]
                if requested_model:
                    existing["requested_model"] = requested_model
                if workspace_dir is not None:
                    existing["workspace_dir"] = workspace_dir
                if group_label is not None:
                    existing["group_label"] = group_label
                if permission_mode is not None:
                    existing["permission_mode"] = permission_mode
                disk = self._load_disk_state_unlocked()
                self._save_disk_state_unlocked(disk)
                return explicit_task_id

            task_id = explicit_task_id or f"task_{int(now * 1000)}_{uuid.uuid4().hex[:6]}"
            record: Dict[str, Any] = {
                "task_id": task_id,
                "pid": os.getpid(),
                "kind": kind,
                "group_label": group_label or "",
                "title": (title or "").strip()[:140],
                "requested_model": requested_model or "deepseek-v4-flash",
                "actual_model": "",
                "fallback_from": "",
                "workspace_dir": workspace_dir or "",
                "permission_mode": permission_mode or "",
                "gear": "",
                "escalated_from": "",
                "pool_tag": "",
                "corpus_snapshot_id": "",
                "status": "running",
                "current_action": "已启动，正在建立双阶段语义 SSE 连接...",
                "started_at": now,
                "finished_at": None,
                "elapsed_seconds": 0.0,
                "steps": [],
                "usage": None,
                "kv_telemetry": None,
                "result_preview": "",
                "error": "",
            }
            self._local_tasks[task_id] = record
            disk = self._load_disk_state_unlocked()
            self._save_disk_state_unlocked(disk)
        return task_id

    def get_task_record(self, task_id: str) -> Optional[Dict[str, Any]]:
        now = time.time()
        with self._lock:
            local_t = self._local_tasks.get(task_id)
            if local_t is not None:
                item = dict(local_t)
                item["steps"] = list(local_t.get("steps") or [])
            else:
                disk = self._load_disk_state_unlocked()
                raw_t = (disk.get("tasks") or {}).get(task_id)
                if not isinstance(raw_t, dict):
                    return None
                item = dict(raw_t)
                item["steps"] = list(raw_t.get("steps") or [])
            if item.get("status") == "running":
                owner_pid = int(item.get("pid") or 0)
                if owner_pid and owner_pid != os.getpid() and not _is_pid_alive(owner_pid):
                    item["status"] = "interrupted"
                    item["current_action"] = "所属服务进程已退出"
                else:
                    item["elapsed_seconds"] = round(max(0.0, now - float(item.get("started_at") or now)), 1)
            return item

    def list_running_tasks(self) -> List[Dict[str, Any]]:
        now = time.time()
        with self._lock:
            disk = self._load_disk_state_unlocked()
            tasks_map: Dict[str, Dict[str, Any]] = dict(disk.get("tasks") or {})
            for tid, t in self._local_tasks.items():
                tasks_map[tid] = dict(t)
            running: List[Dict[str, Any]] = []
            for t in tasks_map.values():
                if t.get("status") != "running":
                    continue
                owner_pid = int(t.get("pid") or 0)
                if owner_pid and owner_pid != os.getpid() and not _is_pid_alive(owner_pid):
                    continue
                item = dict(t)
                item["steps"] = list(t.get("steps") or [])
                item["elapsed_seconds"] = round(max(0.0, now - float(item.get("started_at") or now)), 1)
                running.append(item)
            running.sort(key=lambda x: float(x.get("started_at") or 0), reverse=True)
            return running

    def add_step(
        self,
        task_id: str,
        label: str,
        detail: str = "",
        file_uri: Optional[str] = None,
        current_action: Optional[str] = None,
    ) -> None:
        now = time.time()
        with self._lock:
            t = self._local_tasks.get(task_id)
            if not t:
                return
            steps: List[Dict[str, Any]] = t.setdefault("steps", [])
            step_entry: Dict[str, Any] = {
                "ts": now,
                "rel_s": round(max(0.0, now - float(t.get("started_at") or now)), 1),
                "label": label[:180],
            }
            if detail:
                step_entry["detail"] = detail[:240]
            if file_uri:
                step_entry["file_uri"] = file_uri
            steps.append(step_entry)
            if len(steps) > self.MAX_STEPS_PER_TASK:
                del steps[: -self.MAX_STEPS_PER_TASK]
            t["current_action"] = (current_action if current_action is not None else label)[:180]
            t["elapsed_seconds"] = round(max(0.0, now - float(t.get("started_at") or now)), 1)
            disk = self._load_disk_state_unlocked()
            self._save_disk_state_unlocked(disk)

    def update_task(self, task_id: str, **fields: Any) -> None:
        now = time.time()
        with self._lock:
            t = self._local_tasks.get(task_id)
            if not t:
                return
            t.update(fields)
            if t.get("status") == "running":
                t["elapsed_seconds"] = round(max(0.0, now - float(t.get("started_at") or now)), 1)
            disk = self._load_disk_state_unlocked()
            self._save_disk_state_unlocked(disk)

    def finish_task(
        self,
        task_id: str,
        ok: bool,
        actual_model: str = "",
        result_preview: str = "",
        error: str = "",
        usage: Optional[Dict[str, Any]] = None,
        fallback_from: str = "",
        handover_status: str = "",
    ) -> None:
        now = time.time()
        with self._lock:
            t = self._local_tasks.get(task_id)
            if not t:
                return
            is_ho = bool(handover_status and handover_status.startswith("ESCALATE_"))
            t["status"] = "done" if ok else ("handover" if is_ho else "error")
            if is_ho:
                t["handover_status"] = handover_status
            t["finished_at"] = now
            t["elapsed_seconds"] = round(max(0.0, now - float(t.get("started_at") or now)), 2)
            if actual_model:
                t["actual_model"] = actual_model
            if fallback_from:
                t["fallback_from"] = fallback_from
            if usage:
                t["usage"] = usage
            if result_preview:
                t["result_preview"] = result_preview.strip()[:1000]
            if error:
                t["error"] = error.strip()[:600]
            if ok:
                t["current_action"] = "执行完成"
            elif is_ho:
                ho_map = {
                    "ESCALATE_TO_ANTIGRAVITY_FAST_SUBAGENT": "已移交 R20 Hydrogen 子代理接管",
                    "ESCALATE_TO_ANTIGRAVITY_HIGH_SUBAGENT": "已移交 R60 Pro 子代理接管",
                    "ESCALATE_TO_MASTER_SELF": "已移交 R60 主控模型亲自接管",
                }
                ho_lbl = ho_map.get(handover_status, "已移交反重力宿主接管")
                t["current_action"] = f"⚡ {ho_lbl}" + (f"（{error[:88]}）" if error else "")
            else:
                t["current_action"] = f"执行失败: {error[:80]}"
            disk = self._load_disk_state_unlocked()
            self._save_disk_state_unlocked(disk)

    def set_channel_probe(self, probe_summary: Dict[str, Any]) -> None:
        with self._lock:
            self._last_channel_probe = probe_summary
            disk = self._load_disk_state_unlocked()
            self._save_disk_state_unlocked(disk)

    def clear_finished(self) -> None:
        with self._lock:
            self._local_tasks = {
                k: v for k, v in self._local_tasks.items() if v.get("status") == "running"
            }
            disk = self._load_disk_state_unlocked()
            disk_tasks = disk.get("tasks") or {}
            disk["tasks"] = {
                k: v
                for k, v in disk_tasks.items()
                if v.get("status") == "running" and _is_pid_alive(int(v.get("pid") or 0))
            }
            self._save_disk_state_unlocked(disk)

    def snapshot(self, base_url: str, probe_tcp: bool = True) -> Dict[str, Any]:
        now = time.time()
        with self._lock:
            disk = self._load_disk_state_unlocked()
            tasks_map: Dict[str, Dict[str, Any]] = dict(disk.get("tasks") or {})
            for tid, t in self._local_tasks.items():
                tasks_map[tid] = dict(t)

            tasks_list: List[Dict[str, Any]] = []
            for t in tasks_map.values():
                item = dict(t)
                if item.get("status") == "running":
                    owner_pid = int(item.get("pid") or 0)
                    if owner_pid and owner_pid != os.getpid() and not _is_pid_alive(owner_pid):
                        item["status"] = "interrupted"
                        item["current_action"] = "所属服务进程已退出"
                    else:
                        item["elapsed_seconds"] = round(max(0.0, now - float(item.get("started_at") or now)), 1)
                tasks_list.append(item)

            tasks_list.sort(key=lambda x: float(x.get("started_at") or 0), reverse=True)
            probe = self._last_channel_probe or disk.get("channel_probe")

        eff_url, _eff_key, transport_mode = _resolve_gateway_target(base_url)
        parsed_url = urllib.parse.urlparse(eff_url)
        host = parsed_url.hostname or "127.0.0.1"
        port = parsed_url.port or (443 if parsed_url.scheme == "https" else 15721)
        router_reachable = False
        if probe_tcp:
            if transport_mode == "ccswitch_local_proxy":
                try:
                    with socket.create_connection((host, port), timeout=0.22):
                        router_reachable = True
                except OSError:
                    router_reachable = False
            elif transport_mode == "codex_synced_standby":
                try:
                    with socket.create_connection((host, port), timeout=1.2):
                        router_reachable = True
                except OSError:
                    router_reachable = False

        running_count = sum(1 for t in tasks_list if t.get("status") == "running")
        done_count = sum(1 for t in tasks_list if t.get("status") == "done")
        handover_count = sum(1 for t in tasks_list if t.get("status") == "handover")
        error_count = sum(1 for t in tasks_list if t.get("status") in ("error", "interrupted"))

        tot_hit = 0
        tot_miss = 0
        tot_reasoning = 0
        tot_out = 0
        tot_cost = 0.0
        tot_saved = 0.0
        reported_cnt = 0
        any_jitter = False
        any_stripped = False
        for t in tasks_list:
            kvt = t.get("kv_telemetry")
            if isinstance(kvt, dict):
                if kvt.get("cache_reported"):
                    reported_cnt += 1
                    tot_hit += int(kvt.get("prompt_cache_hit_tokens") or 0)
                    tot_miss += int(kvt.get("prompt_cache_miss_tokens") or 0)
                tot_reasoning += int(kvt.get("reasoning_tokens") or 0)
                tot_out += int(kvt.get("total_output_tokens") or 0)
                tot_cost += float(kvt.get("estimated_cost_usd") or 0.0)
                tot_saved += float(kvt.get("saved_usd") or 0.0)
                if kvt.get("relay_pool_jitter_warning"):
                    any_jitter = True
                if kvt.get("gateway_stripped_reasoning"):
                    any_stripped = True

        corpus_pools = CORPUS_MGR.list_public()
        if any(p.get("relay_pool_jitter_warning") or p.get("non_sticky_key_pool") for p in corpus_pools):
            any_jitter = True
        kv_denom = tot_hit + tot_miss
        overall_ratio = round(tot_hit / kv_denom, 4) if kv_denom > 0 else None
        cot_load_ratio = round(min(1.0, tot_reasoning / float(tot_out)), 4) if tot_out > 0 else None

        whitelist_cards = _compute_whitelist_channel_cards(tasks_list, probe)
        host_takeovers = ROUTER.snapshot_host_takeovers()
        blocked_channels = (probe or {}).get("blocked_models") or []

        return {
            "ok": True,
            "server_version": SERVER_VERSION,
            "base_url": base_url,
            "transport_mode": transport_mode,
            "router_reachable": router_reachable,
            "codex_configured_model": _get_codex_configured_model() or "",
            "billing_window": inspect_billing_window(),
            "whitelist_channels": whitelist_cards,
            "host_takeover_card": host_takeovers,
            "blocked_non_whitelist_models": blocked_channels,
            "warm_pools": WARM_REGISTRY.snapshot_active(),
            "kv_cache_summary": {
                "reported_tasks": reported_cnt,
                "prompt_cache_hit_tokens": tot_hit,
                "prompt_cache_miss_tokens": tot_miss,
                "overall_cache_hit_ratio": overall_ratio,
                "overall_cot_load_ratio": cot_load_ratio,
                "total_reasoning_tokens": tot_reasoning,
                "total_output_tokens": tot_out,
                "estimated_cost_usd": round(tot_cost, 6),
                "saved_usd": round(tot_saved, 6),
                "relay_pool_jitter_warning": any_jitter,
                "gateway_stripped_reasoning": any_stripped,
            },
            "corpus_pools": corpus_pools,
            "counts": {
                "total": len(tasks_list),
                "running": running_count,
                "done": done_count,
                "handover": handover_count,
                "error": error_count,
            },
            "audit_log_path": AUDIT_LOGGER.log_path,
            "audit_log_uri": _path_to_file_uri(AUDIT_LOGGER.log_path),
            "audit_event_count": AUDIT_LOGGER.total_buffered(),
            "audit_events": AUDIT_LOGGER.tail_recent(80),
            "channel_probe": probe,
            "tasks": tasks_list,
            "server_time": now,
        }


TRACKER = LiveTaskTracker(STATE_FILE_PATH)

DEFAULT_DISPATCH_SYNC_WAIT_S = 195.0
MAX_DISPATCH_SYNC_WAIT_S = 240.0
COMPLETED_JOBS_DIR = os.path.join(os.path.dirname(STATE_FILE_PATH), "ccswitch_completed_jobs")


def _normalize_ws_for_dedup(workspace_dir: str) -> str:
    if not workspace_dir:
        return ""
    try:
        return os.path.normcase(os.path.realpath(workspace_dir))
    except Exception:
        return os.path.normcase(workspace_dir.strip())


def _normalize_obj_for_dedup(text: str) -> str:
    return " ".join((text or "").strip().lower().split())


def _format_task_live_progress(t_rec: Dict[str, Any]) -> Dict[str, Any]:
    steps = list(t_rec.get("steps") or [])
    recent_steps = [
        f"+{s.get('rel_s', 0)}s {s.get('label', '')}"
        for s in steps[-10:]
        if isinstance(s, dict) and s.get("label")
    ]
    kvt = t_rec.get("kv_telemetry") if isinstance(t_rec.get("kv_telemetry"), dict) else {}
    return {
        "job_id": t_rec.get("task_id"),
        "task_id": t_rec.get("task_id"),
        "kind": t_rec.get("kind"),
        "model": t_rec.get("actual_model") or t_rec.get("requested_model"),
        "gear": t_rec.get("gear") or "AUTO",
        "workspace_dir": t_rec.get("workspace_dir") or "",
        "status": t_rec.get("status"),
        "elapsed_seconds": t_rec.get("elapsed_seconds", 0.0),
        "current_action": t_rec.get("current_action") or "",
        "steps_logged_count": len(steps),
        "recent_actions": recent_steps,
        "kv_telemetry_so_far": {
            "prompt_cache_hit_tokens": kvt.get("prompt_cache_hit_tokens", 0),
            "cache_hit_ratio": kvt.get("cache_hit_ratio", 0.0),
            "reasoning_tokens": kvt.get("reasoning_tokens", 0),
            "saved_usd": kvt.get("saved_usd", 0.0),
        } if kvt else None,
    }


def _format_running_workers_banner(tasks_list: List[Dict[str, Any]]) -> str:
    running = [t for t in tasks_list if t.get("status") == "running"]
    if not running:
        return ""
    lines = [
        f"\n[ACTIVE_RUNNING_SUBAGENTS ({len(running)} running — DO NOT SPAWN DUPLICATES)]:"
    ]
    for t in running[:6]:
        prog = _format_task_live_progress(t)
        recent_tail = "; ".join(prog["recent_actions"][-3:]) if prog["recent_actions"] else "initializing SSE"
        jid = prog["job_id"]
        poll_tool = "ccswitch_explore_codebase" if prog["kind"] == "explore" else "ccswitch_dispatch"
        lines.append(
            f"  • job_id={jid} | kind={prog['kind']} | model={prog['model']} ({prog['gear']}) | "
            f"elapsed={prog['elapsed_seconds']}s | action={prog['current_action']} | "
            f"recent=[{recent_tail}] -> Wait/Attach via {poll_tool}(job_id='{jid}')"
        )
    return "\n".join(lines)


class BackgroundDispatchJobRegistry:
    """
    Two-Phase Sync-Wait + Async Job Handoff Registry (`sync_wait_s = 195s` < Antigravity's `300s` MCP RPC ceiling).
    Prevents long multi-step ReAct sub-agents (`gpt-6.3-astra` 10-16 step codebase audits) from triggering
    opaque host MCP RPC timeouts and prevents blind duplicate sub-agent respawns.
    """

    MAX_MEMORY_JOBS = 64
    MAX_DISK_JOBS = 40

    def __init__(self, jobs_dir: str) -> None:
        self._jobs_dir = jobs_dir
        self._lock = threading.Lock()
        self._jobs: Dict[str, Dict[str, Any]] = {}
        self._active_by_dedup: Dict[str, str] = {}

    def compute_dedup_key(
        self,
        kind: str,
        workspace_dir: str,
        canonical_model: str,
        objective_text: str,
    ) -> str:
        blob = (
            f"{kind}|{_normalize_ws_for_dedup(workspace_dir)}|"
            f"{(canonical_model or '').strip().lower()}|"
            f"{_normalize_obj_for_dedup(objective_text)[:240]}"
        )
        return "dedup_" + hashlib.sha256(blob.encode("utf-8")).hexdigest()[:20]

    def _job_file_path(self, job_id: str) -> str:
        safe_id = re.sub(r"[^a-zA-Z0-9_.-]", "_", job_id)
        return os.path.join(self._jobs_dir, f"{safe_id}.json")

    def _persist_completed_envelope(self, job_id: str, envelope: Dict[str, Any]) -> None:
        try:
            os.makedirs(self._jobs_dir, exist_ok=True)
            _atomic_write_json(self._job_file_path(job_id), envelope)
            entries = [
                os.path.join(self._jobs_dir, fn)
                for fn in os.listdir(self._jobs_dir)
                if fn.endswith(".json")
            ]
            if len(entries) > self.MAX_DISK_JOBS:
                entries.sort(key=lambda p: os.path.getmtime(p))
                for old_p in entries[: len(entries) - self.MAX_DISK_JOBS]:
                    try:
                        os.remove(old_p)
                    except OSError:
                        pass
        except Exception:
            pass

    def _load_persisted_envelope(self, job_id: str) -> Optional[Dict[str, Any]]:
        fp = self._job_file_path(job_id)
        if not os.path.isfile(fp):
            return None
        try:
            with open(fp, "r", encoding="utf-8") as f:
                data = json.load(f)
            return data if isinstance(data, dict) else None
        except Exception:
            return None

    def submit_or_attach(
        self,
        *,
        kind: str,
        workspace_dir: str,
        canonical_model: str,
        title_or_objective: str,
        group_label: str,
        tracker: LiveTaskTracker,
        runner_fn: Callable[[str, threading.Event], Dict[str, Any]],
        force_new_duplicate: bool = False,
        preallocate_tracker_card: bool = True,
    ) -> Tuple[str, bool]:
        dedup_key = self.compute_dedup_key(kind, workspace_dir, canonical_model, title_or_objective)
        norm_ws = _normalize_ws_for_dedup(workspace_dir)
        norm_title_prefix = _normalize_obj_for_dedup(title_or_objective)[:96]

        with self._lock:
            if not force_new_duplicate:
                existing_id = self._active_by_dedup.get(dedup_key)
                if existing_id:
                    ex_job = self._jobs.get(existing_id)
                    if ex_job and not ex_job["done_event"].is_set():
                        return existing_id, True

        # Cross-PID duplicate check against shared `ccswitch_live_state.json`
        if not force_new_duplicate and norm_title_prefix:
            for rt in tracker.list_running_tasks():
                rt_ws = _normalize_ws_for_dedup(str(rt.get("workspace_dir") or ""))
                rt_model = str(rt.get("requested_model") or "").strip().lower()
                rt_title = _normalize_obj_for_dedup(str(rt.get("title") or ""))[:96]
                if (
                    rt.get("kind") == kind
                    and rt_ws == norm_ws
                    and rt_model == canonical_model.lower()
                    and rt_title == norm_title_prefix
                ):
                    return str(rt["task_id"]), True

        if preallocate_tracker_card:
            job_id = tracker.start_task(
                kind=kind,
                title=title_or_objective,
                requested_model=canonical_model,
                workspace_dir=workspace_dir,
                group_label=group_label,
            )
        else:
            job_id = f"batch_{int(time.time() * 1000)}_{uuid.uuid4().hex[:6]}"

        done_ev = threading.Event()
        cancel_ev = threading.Event()
        job_rec: Dict[str, Any] = {
            "job_id": job_id,
            "dedup_key": dedup_key,
            "kind": kind,
            "workspace_dir": workspace_dir,
            "canonical_model": canonical_model,
            "objective": (title_or_objective or "")[:240],
            "started_at": time.time(),
            "done_event": done_ev,
            "cancel_event": cancel_ev,
            "result": None,
            "exception": None,
        }

        with self._lock:
            self._jobs[job_id] = job_rec
            self._active_by_dedup[dedup_key] = job_id
            if len(self._jobs) > self.MAX_MEMORY_JOBS:
                done_keys = [
                    k for k, v in self._jobs.items() if v["done_event"].is_set() and k != job_id
                ]
                done_keys.sort(key=lambda k: float(self._jobs[k].get("started_at") or 0))
                for old_k in done_keys[: max(0, len(self._jobs) - self.MAX_MEMORY_JOBS)]:
                    self._jobs.pop(old_k, None)

        def _bg_worker() -> None:
            try:
                res_env = runner_fn(job_id, cancel_ev)
                if isinstance(res_env, dict):
                    res_env.setdefault("job_id", job_id)
                    res_env.setdefault("task_id", job_id)
                    self._persist_completed_envelope(job_id, res_env)
                job_rec["result"] = res_env
            except Exception as exc:
                job_rec["exception"] = exc
            finally:
                with self._lock:
                    if self._active_by_dedup.get(dedup_key) == job_id:
                        self._active_by_dedup.pop(dedup_key, None)
                done_ev.set()

        t = threading.Thread(target=_bg_worker, name=f"ccswitch-job-{job_id}", daemon=True)
        t.start()
        return job_id, False

    def cancel_job(self, job_id: str, tracker: LiveTaskTracker) -> Dict[str, Any]:
        with self._lock:
            job = self._jobs.get(job_id)
        if job is not None:
            job["cancel_event"].set()
            return {
                "protocol_version": "1.5",
                "ok": True,
                "job_id": job_id,
                "status": "CANCEL_SIGNALLED",
                "already_finished": job["done_event"].is_set(),
                "executive_summary": f"已向后台子代理任务 {job_id} 发送停止信号。",
            }
        t_rec = tracker.get_task_record(job_id)
        return {
            "protocol_version": "1.5",
            "ok": False,
            "job_id": job_id,
            "status": "JOB_NOT_IN_CURRENT_PROCESS",
            "task_status": t_rec.get("status") if t_rec else "not_found",
            "error": f"Job '{job_id}' is not owned by current server PID {os.getpid()}.",
        }

    def build_running_async_envelope(
        self,
        *,
        job_id: str,
        poll_tool_name: str,
        tracker: LiveTaskTracker,
        deduplicated_attach: bool = False,
    ) -> Dict[str, Any]:
        t_rec = tracker.get_task_record(job_id)
        if t_rec is not None:
            prog = _format_task_live_progress(t_rec)
            cur_act = prog["current_action"]
            steps_n = prog["steps_logged_count"]
            el_s = prog["elapsed_seconds"]
            mdl = prog["model"]
        else:
            all_run = tracker.list_running_tasks()
            prog = {
                "job_id": job_id,
                "batch_running_count": len(all_run),
                "running_workers": [_format_task_live_progress(r) for r in all_run[:8]],
            }
            cur_act = f"批量子代理集群并行执行中 ({len(all_run)} 个活跃工单)"
            steps_n = sum(len(r.get("steps") or []) for r in all_run)
            el_s = max((float(r.get("elapsed_seconds") or 0.0) for r in all_run), default=0.0)
            mdl = "batch_pool"

        return {
            "protocol_version": "1.5",
            "ok": True,
            "status": "RUNNING_ASYNC",
            "job_id": job_id,
            "task_id": job_id,
            "deduplicated_attach": deduplicated_attach,
            "DO_NOT_RESPAWN_WARNING": (
                f"CRITICAL: Sub-agent job '{job_id}' ({mdl}) is HEALTHY and ACTIVELY THINKING / READING FILES "
                f"in the background (elapsed={el_s}s, {steps_n} tool actions logged, current='{cur_act}'). "
                "DO NOT assume startup failed, DO NOT call invoke_subagent, and DO NOT launch another "
                f"ccswitch_dispatch or ccswitch_chat! Call {poll_tool_name}(job_id='{job_id}') immediately to "
                "continue waiting for its next progress window or final report."
            ),
            "executive_summary": (
                f"子代理 {job_id} ({mdl}) 正在后台健康运行与翻阅文件中（已运行 {el_s}s，已完成 {steps_n} 步工具动作，"
                f"当前状态：{cur_act}）。请直接调用 {poll_tool_name}(job_id='{job_id}') 继续等待最终回包，严禁重复启动新子代理！"
            ),
            "live_progress": prog,
            "next_tool_call": {
                "tool": poll_tool_name,
                "arguments": {
                    "job_id": job_id,
                    "sync_wait_s": int(DEFAULT_DISPATCH_SYNC_WAIT_S),
                },
            },
        }

    def wait_or_handoff(
        self,
        *,
        job_id: str,
        sync_wait_s: Optional[float],
        poll_tool_name: str,
        tracker: LiveTaskTracker,
        deduplicated_attach: bool = False,
    ) -> Dict[str, Any]:
        raw_wait = float(sync_wait_s) if sync_wait_s is not None else DEFAULT_DISPATCH_SYNC_WAIT_S
        eff_wait = max(0.05, min(MAX_DISPATCH_SYNC_WAIT_S, raw_wait))

        with self._lock:
            job = self._jobs.get(job_id)

        if job is not None:
            if job["done_event"].wait(timeout=eff_wait):
                if job["exception"] is not None:
                    raise job["exception"]
                out = dict(job["result"] or {})
                out.setdefault("job_id", job_id)
                out.setdefault("task_id", job_id)
                if deduplicated_attach:
                    out["deduplicated_attach"] = True
                return out
            return self.build_running_async_envelope(
                job_id=job_id,
                poll_tool_name=poll_tool_name,
                tracker=tracker,
                deduplicated_attach=deduplicated_attach,
            )

        # Fallback: completed envelope saved on disk or running in a sibling MCP server PID
        deadline = time.monotonic() + eff_wait
        while True:
            persisted = self._load_persisted_envelope(job_id)
            if persisted is not None:
                if deduplicated_attach:
                    persisted["deduplicated_attach"] = True
                return persisted

            t_rec = tracker.get_task_record(job_id)
            if t_rec is None:
                return {
                    "protocol_version": "1.5",
                    "ok": False,
                    "status": "JOB_NOT_FOUND",
                    "job_id": job_id,
                    "error": (
                        f"Unknown job_id '{job_id}'. Call ccswitch_dispatch(list_running_only=True) "
                        "to inspect currently running background sub-agents."
                    ),
                }
            st = str(t_rec.get("status") or "")
            if st != "running":
                ho_st = str(t_rec.get("handover_status") or "")
                mapped_status = "PASS" if st == "done" else (ho_st if st == "handover" and ho_st else "FAIL")
                return {
                    "protocol_version": "1.5",
                    "ok": (st == "done"),
                    "job_id": job_id,
                    "task_id": job_id,
                    "status": mapped_status,
                    "deduplicated_attach": deduplicated_attach,
                    "executive_summary": str(t_rec.get("result_preview") or t_rec.get("error") or t_rec.get("current_action") or ""),
                    "telemetry": t_rec.get("kv_telemetry") or {},
                }

            rem = deadline - time.monotonic()
            if rem <= 0:
                return self.build_running_async_envelope(
                    job_id=job_id,
                    poll_tool_name=poll_tool_name,
                    tracker=tracker,
                    deduplicated_attach=deduplicated_attach,
                )
            time.sleep(min(0.5, rem))


DISPATCH_JOBS = BackgroundDispatchJobRegistry(COMPLETED_JOBS_DIR)


def _sync_runtime_state_atomic(base_url: str = DEFAULT_BASE_URL) -> None:
    """
    PRD Section 6.2: Atomically writes `ccswitch_runtime_state.json` via temp file + `os.replace`
    for 0-token `#ccswitch` hook lookup.
    """
    snap = TRACKER.snapshot(base_url, probe_tcp=False)
    compact_ledger = {
        "version": SERVER_VERSION,
        "updated_at": time.time(),
        "base_url": base_url,
        "audit_log_path": AUDIT_LOGGER.log_path,
        "billing_window": snap["billing_window"],
        "whitelist_channels": snap["whitelist_channels"],
        "host_takeover_card": snap["host_takeover_card"],
        "blocked_non_whitelist_count": len(snap["blocked_non_whitelist_models"]),
        "kv_cache_summary": snap["kv_cache_summary"],
        "counts": snap["counts"],
    }
    for path in RUNTIME_LEDGER_PATHS:
        _atomic_write_json(path, compact_ledger)


def _get_codex_configured_model() -> Optional[str]:
    cfg_path = os.path.expanduser("~/.codex/config.toml")
    try:
        if not os.path.exists(cfg_path):
            return None
        with open(cfg_path, "r", encoding="utf-8", errors="replace") as f:
            for line in f:
                s = line.strip()
                if s.startswith("["):
                    break
                m = re.match(r'^model\s*=\s*["\']([^"\']+)["\']', s)
                if m:
                    return m.group(1)
    except OSError:
        return None
    return None


def _read_codex_synced_standby() -> Optional[Tuple[str, str]]:
    """
    Reads the active CC-Switch-synced provider (`base_url`, bearer token) from `~/.codex/config.toml`
    purely in-memory as an automatic standby target when CC Switch's local 127.0.0.1:15721 proxy
    daemon is toggled off (e.g., right after updating an API key in CC Switch Desktop or after reboot).
    Never logs, persists, or exposes the bearer token outside outbound HTTP `Authorization` headers.
    """
    cfg_path = os.path.expanduser("~/.codex/config.toml")
    try:
        if not os.path.exists(cfg_path):
            return None
        with open(cfg_path, "r", encoding="utf-8", errors="replace") as f:
            lines = f.readlines()
    except OSError:
        return None

    provider_name = "custom"
    in_top = True
    sections: Dict[str, Dict[str, str]] = {}
    cur_sec = ""
    for raw_ln in lines:
        s = raw_ln.strip()
        if not s or s.startswith("#"):
            continue
        if s.startswith("[") and s.endswith("]"):
            in_top = False
            cur_sec = s[1:-1].strip()
            sections.setdefault(cur_sec, {})
            continue
        m_kv = re.match(r'^([A-Za-z0-9_.-]+)\s*=\s*["\']([^"\']*)["\']', s)
        if not m_kv:
            continue
        k, v = m_kv.group(1), m_kv.group(2)
        if in_top and k == "model_provider" and v:
            provider_name = v
        elif cur_sec:
            sections[cur_sec][k] = v

    target_sec = sections.get(f"model_providers.{provider_name}") or sections.get("model_providers.custom") or {}
    c_url = (target_sec.get("base_url") or "").strip().rstrip("/")
    if not c_url.startswith(("http://", "https://")):
        return None
    parsed_c = urllib.parse.urlparse(c_url)
    if (parsed_c.hostname in ("127.0.0.1", "localhost")) and (parsed_c.port == 15721):
        return None

    token = (target_sec.get("experimental_bearer_token") or "").strip()
    if not token and target_sec.get("env_key"):
        token = (os.environ.get(target_sec["env_key"]) or "").strip()
    if not token:
        auth_path = os.path.expanduser("~/.codex/auth.json")
        try:
            if os.path.exists(auth_path):
                with open(auth_path, "r", encoding="utf-8", errors="replace") as af:
                    ad = json.load(af)
                if isinstance(ad, dict):
                    token = str(ad.get("OPENAI_API_KEY") or ad.get("api_key") or "").strip()
        except (OSError, ValueError):
            pass

    return (c_url, token or DEFAULT_API_KEY)


def _resolve_gateway_target(requested_base_url: str) -> Tuple[str, str, str]:
    """
    Returns `(effective_base_url, effective_api_key, transport_mode)`:
      - Primary: local CC Switch proxy (`http://127.0.0.1:15721/v1`, `PROXY_MANAGED`) whenever listening;
      - Standby: CC-Switch-synced active provider in `~/.codex/config.toml` when `127.0.0.1:15721` is off.
    """
    clean_req = (requested_base_url or DEFAULT_BASE_URL).strip().rstrip("/")
    if clean_req != DEFAULT_BASE_URL.rstrip("/"):
        return clean_req, DEFAULT_API_KEY, "custom_base_url"

    parsed_def = urllib.parse.urlparse(clean_req)
    def_host = parsed_def.hostname or "127.0.0.1"
    def_port = parsed_def.port or 15721
    try:
        with socket.create_connection((def_host, def_port), timeout=0.18):
            return clean_req, DEFAULT_API_KEY, "ccswitch_local_proxy"
    except OSError:
        standby = _read_codex_synced_standby()
        if standby is not None:
            return standby[0], standby[1], "codex_synced_standby"
        return clean_req, DEFAULT_API_KEY, "ccswitch_local_proxy"


def _resolve_default_whitelisted_model() -> str:
    codex_m = _get_codex_configured_model()
    if codex_m:
        try:
            return resolve_whitelist_model(codex_m).canonical_id
        except WhitelistValidationError:
            pass
    return "deepseek-v4-flash"


def _http_json(
    method: str,
    url: str,
    payload: Optional[Dict[str, Any]] = None,
    timeout: float = 30.0,
    api_key: Optional[str] = None,
) -> Tuple[int, Any]:
    parsed_url = urllib.parse.urlparse(url)
    host = parsed_url.hostname or "127.0.0.1"
    port = parsed_url.port or (443 if parsed_url.scheme == "https" else 80)
    try:
        with socket.create_connection((host, port), timeout=3.0):
            pass
    except OSError as exc:
        raise RuntimeError(
            f"无法连接到网关路由 ({host}:{port})，请确认 CC Switch 已开启「本地路由」服务或上游网络可达。({exc})"
        ) from exc

    data = None
    headers = {
        "Authorization": f"Bearer {api_key or DEFAULT_API_KEY}",
        "Accept": "application/json",
    }
    if payload is not None:
        data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        headers["Content-Type"] = "application/json"

    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with _NO_PROXY_OPENER.open(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8", errors="replace")
            return resp.status, json.loads(raw) if raw.strip() else {}
    except urllib.error.HTTPError as e:
        raw = e.read().decode("utf-8", errors="replace")
        try:
            parsed = json.loads(raw)
        except Exception:
            parsed = {"raw_error": raw}
        return e.code, parsed


def _fetch_models(base_url: str) -> List[Dict[str, Any]]:
    eff_url, eff_key, _tmode = _resolve_gateway_target(base_url)
    raw_list: List[Any] = []
    try:
        status, data = _http_json("GET", f"{eff_url}/models", timeout=15.0, api_key=eff_key)
        if status < 400 and isinstance(data, dict):
            raw_list = data.get("models") if "models" in data else (data.get("data") or [])
    except Exception:
        raw_list = []

    if not raw_list:
        cat_path = os.path.expanduser("~/.codex/cc-switch-model-catalog.json")
        try:
            if os.path.exists(cat_path):
                with open(cat_path, "r", encoding="utf-8", errors="replace") as cf:
                    cat_obj = json.load(cf)
                if isinstance(cat_obj, dict) and isinstance(cat_obj.get("models"), list):
                    raw_list = cat_obj["models"]
        except (OSError, ValueError):
            pass
        if not raw_list:
            # Re-run to surface genuine connection error if neither /models nor catalog exists
            status, data = _http_json("GET", f"{eff_url}/models", timeout=15.0, api_key=eff_key)
            if status >= 400:
                raise RuntimeError(f"GET /models failed (HTTP {status})")
    out: List[Dict[str, Any]] = []
    discovered_ids = set()
    for item in raw_list or []:
        if not isinstance(item, dict):
            continue
        model_id = item.get("slug") or item.get("id") or item.get("name")
        if model_id:
            mid = str(model_id)
            discovered_ids.add(mid)
            is_wl = True
            canonical_id = None
            rank = None
            try:
                sp = resolve_whitelist_model(mid)
                canonical_id = sp.canonical_id
                rank = sp.rank
            except WhitelistValidationError:
                is_wl = False
            out.append({
                "id": mid,
                "display_name": item.get("display_name") or mid,
                "context_window": item.get("context_window"),
                "whitelisted": is_wl,
                "canonical_id": canonical_id,
                "rank": rank,
            })

    # Lock DeepSeek outbound wire slug to single canonical online name to prevent sticky hash split!
    if "deepseek-v4-flash" in discovered_ids:
        PROFILE_STORE.update("deepseek-v4-flash", wire_model_slug="deepseek-v4-flash")
    elif "deepseek-flash" in discovered_ids:
        PROFILE_STORE.update("deepseek-v4-flash", wire_model_slug="deepseek-flash")
    return out


def _probe_whitelist_channel(base_url: str, canonical_id: str) -> Dict[str, Any]:
    """
    PRD Section 6.2 & Table 2.2:
    - Uses `G0` SSE ping (`thinking: disabled`, `max_tokens: 256` on DeepSeek; `reasoning_effort: "low"`,
      `max_tokens: 1024` on Sol & Astra — NEVER `"ultra"` on ping!).
    - Auto-detects `COT_STARVED` (`finish_reason == "length"` with empty content & `reasoning_tokens > 0`)
      and automatically retries ping with `max_tokens = 4096`.
    """
    eff_url, eff_key, _tmode = _resolve_gateway_target(base_url)
    spec = SPEC_BY_CANONICAL[canonical_id]
    sse_res, audit_meta = call_whitelist_sse(
        base_url=eff_url,
        api_key=eff_key,
        spec=spec,
        profile_store=PROFILE_STORE,
        messages=[{"role": "user", "content": "Reply OK"}],
        gear="G0",
        is_ping=True,
    )
    cot_starved = False
    if not sse_res.ok and sse_res.fault.cot_truncated:
        cot_starved = True
        PROFILE_STORE.update(canonical_id, cot_starved_on_ping=True)
        sse_res, audit_meta = call_whitelist_sse(
            base_url=eff_url,
            api_key=eff_key,
            spec=spec,
            profile_store=PROFILE_STORE,
            messages=[{"role": "user", "content": "Reply OK"}],
            gear="G0",
            is_ping=True,
            requested_max_tokens=4096,
        )

    prof = PROFILE_STORE.get(canonical_id)
    return {
        "id": prof.wire_model_slug,
        "canonical_id": canonical_id,
        "rank": spec.rank,
        "whitelisted": True,
        "available": sse_res.ok,
        "status": sse_res.http_status,
        "ttft_ms": sse_res.ttft_ms,
        "latency_ms": sse_res.ttft_ms if sse_res.ttft_ms is not None else sse_res.elapsed_ms,
        "effective_effort": audit_meta.get("effective_effort"),
        "cot_starved_bumped": cot_starved or prof.cot_starved_on_ping,
        "opaque_cot_stripped": prof.opaque_cot_stripped,
        "reports_kv_cache": prof.reports_kv_cache,
        "upstream_model": sse_res.model,
        "error": "" if sse_res.ok else f"{sse_res.fault.reason_code}: {sse_res.fault.detail[:160]}",
    }


def _run_full_channel_probe(base_url: str) -> Dict[str, Any]:
    """Probes the 5 Whitelisted External Channels via G0 SSE ping and catalogs blocked non-whitelist channels."""
    try:
        catalog = _fetch_models(base_url)
    except Exception:
        catalog = []

    blocked_models = [
        {"id": m["id"], "display_name": m.get("display_name") or m["id"], "blocked_by_whitelist": True}
        for m in catalog
        if not m.get("whitelisted")
    ]

    probes: List[Dict[str, Any]] = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=5) as pool:
        fut_map = {
            pool.submit(_probe_whitelist_channel, base_url, spec.canonical_id): spec.canonical_id
            for spec in WHITELIST_SPECS
        }
        for fut in concurrent.futures.as_completed(fut_map):
            probes.append(fut.result())

    rank_order = {spec.canonical_id: idx for idx, spec in enumerate(WHITELIST_SPECS)}
    probes.sort(key=lambda x: rank_order.get(str(x.get("canonical_id")), 99))
    online = [p["canonical_id"] for p in probes if p.get("available")]

    summary = {
        "probed_at": time.time(),
        "total_gateway_models": len(catalog) if catalog else len(WHITELIST_SPECS),
        "whitelist_total": len(WHITELIST_SPECS),
        "online_models": online,
        "probe_details": probes,
        "blocked_models": blocked_models,
    }
    TRACKER.set_channel_probe(summary)
    AUDIT_LOGGER.record(
        category="PROBE",
        event_type="whitelist_g0_probe",
        summary=(
            f"G0 五通道测活完成: 在线 {len(online)}/{len(WHITELIST_SPECS)} "
            f"({', '.join(online) if online else '无在线通道'})"
        ),
        details={
            "online_models": online,
            "ttft_by_channel": {p["canonical_id"]: p.get("ttft_ms") for p in probes},
            "errors": {p["canonical_id"]: p.get("error") for p in probes if p.get("error")},
        },
    )
    _sync_runtime_state_atomic(base_url)
    return summary


def _call_model_sse(
    base_url: str,
    model: str,
    prompt: str,
    system_prompt: Optional[str] = None,
    max_tokens: Optional[int] = None,
    gear: Optional[str] = None,
    wire_dialect: str = "openai_compat",
    corpus_snapshot_id: Optional[str] = None,
    raw_extra_params: Optional[Dict[str, Any]] = None,
    allow_escalation: bool = True,
    soft_total_deadline_s: Optional[float] = 270.0,
    complexity: str = "standard",
    advisory_mode: str = "chat",
) -> Dict[str, Any]:
    """
    Single-turn / panel model invocation strictly enforcing the 5-Model Whitelist,
    Table 2.2 parameter sanitization, Two-Stage Semantic SSE Watchdog, and Unidirectional Router.
    """
    init_spec = resolve_whitelist_model(model)
    snap_rec = CORPUS_MGR.get_internal(corpus_snapshot_id) if corpus_snapshot_id else None
    prefix_toks = int(snap_rec["estimated_prefix_tokens"]) if snap_rec else (len(system_prompt or "") // 4 + len(prompt) // 4)

    decision = route_reasoning_gear(
        TaskProfile(
            prefix_tokens=prefix_toks,
            requires_reasoning=(str(gear or "").upper() != "G0"),
            complexity="trivial" if complexity == "trivial" else "standard",
            expected_react_steps=1,
            corpus_snapshot_id=corpus_snapshot_id or "",
        ),
        explicit_gear=gear,
        warm_registry=WARM_REGISTRY,
    )

    if snap_rec:
        messages = CORPUS_MGR.build_layered_messages(
            snap_rec,
            layer3_ticket_text=(f"{system_prompt}\n\n{prompt}" if system_prompt else prompt),
            include_dirty_overrides=True,
        )
    else:
        messages = []
        if system_prompt:
            messages.append({"role": "system", "content": system_prompt})
        messages.append({"role": "user", "content": prompt})

    excluded: set = set()
    escalation_reasons: List[str] = []

    while True:
        sel = ROUTER.select_for_initial_or_channel_fault(
            requested_model=init_spec.canonical_id,
            current_rank=init_spec.rank,
            expected_steps=1,
            remaining_steps=1,
            allow_host_rank20=False,
            requires_reasoning=decision.thinking,
            excluded_channels=excluded,
        )
        if not allow_escalation and sel.canonical_model != init_spec.canonical_id:
            _sync_runtime_state_atomic(base_url)
            return {
                "ok": False,
                "status": "CHANNEL_TRIAGED_SKIPPED",
                "requested_model": init_spec.canonical_id,
                "final_model": init_spec.canonical_model if hasattr(init_spec, "canonical_model") else init_spec.canonical_id,
                "initial_rank": init_spec.rank,
                "final_rank": init_spec.rank,
                "escalation_reasons": escalation_reasons,
                "error": f"Channel {init_spec.canonical_id} unavailable/tripped in parallel panel slot ({'; '.join(escalation_reasons) or sel.reason})",
            }
        if sel.kind == "HOST_HANDOVER":
            full_chain = escalation_reasons + [sel.reason]
            chain_txt = " -> ".join(full_chain)
            AUDIT_LOGGER.record(
                category="ESCALATION",
                event_type="host_handover",
                channel=init_spec.canonical_id,
                summary=f"[{init_spec.canonical_id} -> {sel.canonical_model}] 触发跨宿主单向接管 ({sel.handover_status})",
                details={
                    "requested_model": init_spec.canonical_id,
                    "handover_target": sel.canonical_model,
                    "handover_status": sel.handover_status,
                    "final_rank": sel.rank,
                    "escalation_reasons": full_chain,
                },
            )
            _sync_runtime_state_atomic(base_url)
            return {
                "ok": False,
                "status": sel.handover_status,
                "requested_model": init_spec.canonical_id,
                "final_model": sel.canonical_model,
                "initial_rank": init_spec.rank,
                "final_rank": sel.rank,
                "escalation_reasons": full_chain,
                "error": chain_txt,
            }

        cur_spec = SPEC_BY_CANONICAL[sel.canonical_model]
        sticky_id = (
            f"ccswitch_{corpus_snapshot_id}_{decision.gear}"
            if (corpus_snapshot_id and cur_spec.family == "deepseek")
            else None
        )
        advisory_eff: Optional[str] = None
        if cur_spec.family == "gpt_astra":
            g_exp = (gear or "").strip().upper()
            if g_exp == "G0":
                advisory_eff = "low"
            elif g_exp == "G1":
                advisory_eff = "medium"
            elif g_exp == "G2":
                advisory_eff = "high"
            elif g_exp == "G3":
                # In multi-model parallel panels, cap slower Rank-40 `gpt-6-astra` to "high";
                # also cap to Codex-standard "high" if this channel has hit an upstream 300s proxy wall.
                advisory_eff = (
                    "high"
                    if (
                        (advisory_mode == "panel" and cur_spec.canonical_id == "gpt-6-astra")
                        or PROFILE_STORE.get(cur_spec.canonical_id).upstream_300s_wall_seen
                    )
                    else None
                )
            else:
                # Default AUTO for single-turn advisory chat/panel: "medium" streams 5,000+ chars cleanly
                # on parallel panels / heavy essays while "high" matches Codex config on concise chats.
                advisory_eff = "medium" if (advisory_mode == "panel" or len(prompt) > 600) else "high"

        eff_url, eff_key, _tmode = _resolve_gateway_target(base_url)
        sse_res, audit_meta = call_whitelist_sse(
            base_url=eff_url,
            api_key=eff_key,
            spec=cur_spec,
            profile_store=PROFILE_STORE,
            messages=messages,
            gear=decision.gear,
            is_ping=False,
            is_prewarm=False,
            wire_dialect="SELF_HOSTED_RAW" if wire_dialect == "vllm_native" else "OPENAI_RELAY",
            requested_max_tokens=max_tokens,
            raw_extra_params=raw_extra_params,
            sticky_session_id=sticky_id,
            soft_total_deadline_s=soft_total_deadline_s,
            allow_partial_text_salvage=True,
            advisory_effort_override=advisory_eff,
        )

        for note in sse_res.self_healed_notes:
            if not note.startswith("preset_"):
                AUDIT_LOGGER.record(
                    category="SELF_HEAL",
                    event_type="dialect_or_wire_self_heal",
                    channel=cur_spec.canonical_id,
                    summary=f"[{cur_spec.canonical_id}] 自动方言/协议自愈: {note} (端点={audit_meta.get('wire_endpoint')}, 档位={audit_meta.get('effective_effort')})",
                    details={
                        "note": note,
                        "wire_endpoint": audit_meta.get("wire_endpoint"),
                        "effective_effort": audit_meta.get("effective_effort"),
                    },
                )

        ROUTER.record_call_fault(cur_spec.canonical_id, sse_res.fault, is_probe=sel.is_half_open_probe)

        if sse_res.fault.bucket == "PAYLOAD_FATAL":
            AUDIT_LOGGER.record(
                category="FAULT",
                event_type="payload_fatal_abort",
                channel=cur_spec.canonical_id,
                summary=f"[{cur_spec.canonical_id}] 载荷硬错误免熔断直交宿主 (weight=0.0): {sse_res.fault.reason_code}",
                details={"fault_code": sse_res.fault.reason_code, "detail": sse_res.fault.detail[:240], "weight": 0.0},
            )
            handover = ROUTER.select_for_payload_fatal(remaining_steps=1, detail=sse_res.fault.detail)
            _sync_runtime_state_atomic(base_url)
            return {
                "ok": False,
                "status": handover.handover_status,
                "requested_model": init_spec.canonical_id,
                "final_model": handover.canonical_model,
                "initial_rank": init_spec.rank,
                "final_rank": handover.rank,
                "error": f"PAYLOAD_FATAL: {sse_res.fault.detail}",
            }

        if sse_res.fault.bucket == "TICKET_SEMANTIC_FAULT":
            AUDIT_LOGGER.record(
                category="FAULT",
                event_type="heavy_cot_deadline_exempted",
                channel=cur_spec.canonical_id,
                summary=(
                    f"[{cur_spec.canonical_id}] 重度思考超单次时限 {soft_total_deadline_s}s 免熔断保护 "
                    f"(TTFT={sse_res.ttft_ms}ms, 通道存活 HTTP 200, 错误权重=0.0)"
                ),
                details={
                    "fault_code": sse_res.fault.reason_code,
                    "weight": 0.0,
                    "ttft_ms": sse_res.ttft_ms,
                    "elapsed_ms": sse_res.elapsed_ms,
                    "effective_effort": audit_meta.get("effective_effort"),
                    "wire_endpoint": audit_meta.get("wire_endpoint"),
                    "detail": sse_res.fault.detail[:240],
                },
            )
            excluded.add(cur_spec.canonical_id)
            escalation_reasons.append(f"{cur_spec.canonical_id}:{sse_res.fault.reason_code}(breaker_exempt_weight=0.0)")
            if not allow_escalation:
                _sync_runtime_state_atomic(base_url)
                return {
                    "ok": False,
                    "status": "HEAVY_COT_DEADLINE_EXEMPTED",
                    "requested_model": init_spec.canonical_id,
                    "final_model": init_spec.canonical_id,
                    "initial_rank": init_spec.rank,
                    "final_rank": init_spec.rank,
                    "escalation_reasons": escalation_reasons,
                    "error": f"{sse_res.fault.reason_code}: {sse_res.fault.detail}",
                }
            continue

        if sse_res.fault.bucket == "CHANNEL_FAULT":
            AUDIT_LOGGER.record(
                category="FAULT",
                event_type="channel_fault",
                channel=cur_spec.canonical_id,
                summary=(
                    f"[{cur_spec.canonical_id}] 通道故障 {sse_res.fault.reason_code} "
                    f"(weight={sse_res.fault.weight}, HTTP={sse_res.http_status}, 耗时={round(sse_res.elapsed_ms/1000.0, 1)}s)"
                ),
                details={
                    "fault_code": sse_res.fault.reason_code,
                    "weight": sse_res.fault.weight,
                    "http_status": sse_res.http_status,
                    "ttft_ms": sse_res.ttft_ms,
                    "elapsed_ms": sse_res.elapsed_ms,
                    "wire_endpoint": audit_meta.get("wire_endpoint"),
                    "detail": sse_res.fault.detail[:240],
                },
            )
            excluded.add(cur_spec.canonical_id)
            escalation_reasons.append(f"{cur_spec.canonical_id}:{sse_res.fault.reason_code}({sse_res.fault.detail[:120]})")
            if not allow_escalation:
                _sync_runtime_state_atomic(base_url)
                return {
                    "ok": False,
                    "status": "CHANNEL_FAULT",
                    "requested_model": init_spec.canonical_id,
                    "final_model": init_spec.canonical_id,
                    "initial_rank": init_spec.rank,
                    "final_rank": init_spec.rank,
                    "escalation_reasons": escalation_reasons,
                    "error": f"{sse_res.fault.reason_code}: {sse_res.fault.detail}",
                }
            continue

        # Success (`NONE`)
        kv_tel = extract_kv_telemetry(
            sse_res.usage,
            gateway_stripped_reasoning=PROFILE_STORE.get(cur_spec.canonical_id).opaque_cot_stripped,
            expected_shared_cache=bool(snap_rec and cur_spec.family == "deepseek"),
        )
        kv_tel["ttft_ms"] = sse_res.ttft_ms
        kv_tel["effective_effort"] = audit_meta.get("effective_effort")
        if snap_rec and corpus_snapshot_id and cur_spec.family == "deepseek":
            jitter = CORPUS_MGR.record_pool_hit_telemetry(
                corpus_snapshot_id,
                decision.gear,
                kv_tel,
                profile_store=PROFILE_STORE,
                canonical_model=cur_spec.canonical_id,
            )
            kv_tel["relay_pool_jitter_warning"] = jitter
        if sse_res.self_healed_notes:
            kv_tel["self_healed_notes"] = sse_res.self_healed_notes

        AUDIT_LOGGER.record(
            category="CALL_OK",
            event_type="sse_call_completed",
            channel=cur_spec.canonical_id,
            summary=(
                f"[{cur_spec.canonical_id}] 完成 ({advisory_mode}, 档位={audit_meta.get('effective_effort')}, "
                f"TTFT={sse_res.ttft_ms}ms, 耗时={round(sse_res.elapsed_ms/1000.0, 1)}s, "
                f"KV命中={round(float(kv_tel.get('cache_hit_ratio') or 0)*100, 1)}%)"
            ),
            details={
                "mode": advisory_mode,
                "wire_endpoint": audit_meta.get("wire_endpoint"),
                "effective_effort": audit_meta.get("effective_effort"),
                "ttft_ms": sse_res.ttft_ms,
                "elapsed_ms": sse_res.elapsed_ms,
                "kv_hit_ratio": kv_tel.get("cache_hit_ratio"),
                "reasoning_tokens": kv_tel.get("reasoning_tokens"),
                "output_tokens": kv_tel.get("total_output_tokens"),
                "escalated_from": init_spec.canonical_id if cur_spec.canonical_id != init_spec.canonical_id else "",
            },
        )
        _sync_runtime_state_atomic(base_url)
        return {
            "ok": True,
            "status": "PASS",
            "requested_model": init_spec.canonical_id,
            "actual_model": cur_spec.canonical_id,
            "upstream_model": sse_res.model,
            "initial_rank": init_spec.rank,
            "final_rank": cur_spec.rank,
            "gear": decision.gear,
            "effective_effort": audit_meta.get("effective_effort"),
            "pool_tag": decision.pool_tag,
            "corpus_snapshot_id": corpus_snapshot_id or None,
            "ttft_ms": sse_res.ttft_ms,
            "elapsed_seconds": round(sse_res.elapsed_ms / 1000.0, 3),
            "content": sse_res.content,
            "reasoning_content": sse_res.reasoning_content,
            "usage": sse_res.usage,
            "kv_telemetry": kv_tel,
            "escalation_reasons": escalation_reasons,
        }


def _attach_files_to_prompt(prompt: str, file_paths: Optional[List[str]], task_id: Optional[str] = None) -> str:
    if not file_paths:
        return prompt
    blocks = [prompt, "\n\n---\nAttached Context Files:"]
    for path in file_paths:
        if task_id:
            TRACKER.add_step(
                task_id,
                f"挂载上下文文件: {os.path.basename(path)}",
                detail=path,
                file_uri=_path_to_file_uri(path),
            )
        try:
            with open(path, "r", encoding="utf-8", errors="replace") as f:
                content = f.read(200_000)
            blocks.append(f"\n### File: {path}\n```\n{content}\n```")
        except Exception as exc:
            blocks.append(f"\n### File: {path}\n[Failed to read file: {exc}]")
    return "\n".join(blocks)


def _safe_resolve_in_workspace(workspace_root: str, rel_path: str) -> str:
    root_real = os.path.realpath(workspace_root)
    candidate = os.path.realpath(os.path.join(root_real, rel_path or "."))
    try:
        common = os.path.commonpath([root_real, candidate])
    except ValueError as exc:
        raise PermissionError(f"Access denied (cross-drive path): {rel_path}") from exc
    if os.path.normcase(common) != os.path.normcase(root_real):
        raise PermissionError(f"Access denied (outside workspace root): {rel_path}")
    return candidate


def _exec_explorer_tool(
    workspace_root: str,
    fn_name: str,
    fn_args: Dict[str, Any],
) -> Tuple[str, str, Optional[str]]:
    try:
        if fn_name == "list_directory":
            rel = str(fn_args.get("path") or ".")
            target = _safe_resolve_in_workspace(workspace_root, rel)
            label = f"浏览目录: {rel}"
            if not os.path.isdir(target):
                return f"Error: '{rel}' is not a directory.", label, None
            entries = sorted(os.listdir(target))
            lines: List[str] = []
            for entry in entries[:200]:
                if entry in IGNORED_DIRS:
                    continue
                full = os.path.join(target, entry)
                suffix = "/" if os.path.isdir(full) else f" ({os.path.getsize(full)} bytes)"
                lines.append(f"{entry}{suffix}")
            if len(entries) > 200:
                lines.append(f"... ({len(entries) - 200} more entries truncated)")
            return ("\n".join(lines) if lines else "(empty directory)"), label, None

        if fn_name == "search_code":
            query = str(fn_args.get("query") or "")
            rel = str(fn_args.get("path") or ".")
            file_pat = str(fn_args.get("file_pattern") or "*")
            label = f"搜索代码: \"{query[:40]}\"" + (f" ({file_pat})" if file_pat != "*" else "")
            if not query:
                return "Error: 'query' must not be empty.", label, None
            target = _safe_resolve_in_workspace(workspace_root, rel)
            try:
                regex = re.compile(query, re.IGNORECASE)
            except re.error:
                regex = re.compile(re.escape(query), re.IGNORECASE)

            matches: List[str] = []
            first_hit_uri: Optional[str] = None
            root_real = os.path.realpath(workspace_root)
            for cur_root, dirs, files in os.walk(target):
                dirs[:] = [d for d in dirs if d not in IGNORED_DIRS]
                for fname in files:
                    if _is_sensitive_filename(fname):
                        continue
                    if file_pat != "*" and not fnmatch.fnmatch(fname, file_pat):
                        continue
                    fpath = os.path.join(cur_root, fname)
                    try:
                        if os.path.getsize(fpath) > 1_000_000:
                            continue
                        with open(fpath, "r", encoding="utf-8", errors="ignore") as f:
                            for idx, line in enumerate(f, 1):
                                if regex.search(line):
                                    if first_hit_uri is None:
                                        first_hit_uri = _path_to_file_uri(fpath)
                                    rel_file = os.path.relpath(fpath, root_real).replace("\\", "/")
                                    matches.append(f"{rel_file}:{idx}: {line.strip()[:200]}")
                                    if len(matches) >= 60:
                                        return (
                                            "\n".join(matches) + "\n... (capped at 60 matches)",
                                            f"{label} -> 60+ 处匹配",
                                            first_hit_uri,
                                        )
                    except OSError:
                        continue
            out = "\n".join(matches) if matches else f"No matches found for '{query}'."
            return out, f"{label} -> {len(matches)} 处匹配", first_hit_uri

        if fn_name == "read_file":
            rel = str(fn_args.get("path") or "")
            start = max(1, int(fn_args.get("start_line") or 1))
            end = max(start, int(fn_args.get("end_line") or (start + 199)))
            if end - start >= 300:
                end = start + 299
            label = f"读取文件: {rel} (L{start}-L{end})"
            if not rel:
                return "Error: 'path' is required.", label, None
            target = _safe_resolve_in_workspace(workspace_root, rel)
            if not os.path.isfile(target):
                return f"Error: '{rel}' does not exist or is not a file.", label, None
            if _is_sensitive_filename(os.path.basename(target)):
                return f"Access denied: reading sensitive file '{rel}' is blocked.", f"拦截敏感文件: {rel}", None
            out_lines: List[str] = []
            total_lines = 0
            with open(target, "r", encoding="utf-8", errors="replace") as f:
                for idx, line in enumerate(f, 1):
                    total_lines = idx
                    if start <= idx <= end:
                        out_lines.append(f"{idx}: {line.rstrip()}")
            header = f"[File: {rel} | lines {start}-{min(end, total_lines)} of {total_lines}]"
            uri = _path_to_file_uri(target)
            return header + "\n" + "\n".join(out_lines)[:24_000], f"读取文件: {rel} (L{start}-L{min(end, total_lines)})", uri

        return f"Error: unknown tool '{fn_name}'.", f"未知工具: {fn_name}", None
    except Exception as exc:
        return f"Tool execution error ({fn_name}): {exc}", f"工具异常 ({fn_name}): {exc}", None


def _run_explore_loop(
    base_url: str,
    workspace_dir: str,
    prompt: str,
    explicit_model: Optional[str] = None,
    max_steps: int = 8,
    max_tokens: Optional[int] = None,
    gear: Optional[str] = None,
    corpus_snapshot_id: Optional[str] = None,
    wire_dialect: str = "openai_compat",
    preallocated_task_id: Optional[str] = None,
    cancel_event: Optional[threading.Event] = None,
) -> Dict[str, Any]:
    eff_url, eff_key, _tmode = _resolve_gateway_target(base_url)
    envelope = run_master_worker_ticket(
        base_url=eff_url,
        workspace_dir=workspace_dir,
        objective=prompt,
        base_exec_explorer_fn=_exec_explorer_tool,
        corpus_mgr=CORPUS_MGR,
        tracker=TRACKER,
        router=ROUTER,
        profile_store=PROFILE_STORE,
        api_key=eff_key,
        explicit_model=explicit_model,
        default_model=_resolve_default_whitelisted_model(),
        corpus_snapshot_id=corpus_snapshot_id,
        explicit_gear=gear,
        complexity="standard",
        requires_reasoning=(str(gear or "").upper() != "G0"),
        wire_dialect=wire_dialect,
        tool_allowlist=["list_directory", "search_code", "read_file", "git_diff_status"],
        max_react_steps=max_steps,
        expected_steps=min(max_steps, 5),
        max_output_tokens=max_tokens,
        group_label="自主翻阅代理",
        on_state_change_cb=lambda: _sync_runtime_state_atomic(base_url),
        audit_logger=AUDIT_LOGGER,
        preallocated_task_id=preallocated_task_id,
        cancel_event=cancel_event,
    )
    if not envelope.get("ok"):
        return envelope
    ra = envelope.get("routing_audit") or {}
    gate = envelope.get("verification_gate") or {}
    tel = envelope.get("telemetry") or {}
    return {
        "ok": True,
        "task_id": envelope.get("task_id"),
        "status": envelope.get("status"),
        "requested_model": ra.get("requested_model"),
        "actual_model": ra.get("final_model"),
        "initial_rank": ra.get("initial_rank"),
        "final_rank": ra.get("final_rank"),
        "gear": ra.get("effective_gear"),
        "effective_effort": ra.get("effective_effort"),
        "permission_policy": "strict_read_only_workspace_sandbox",
        "steps_used": gate.get("steps_consumed"),
        "elapsed_seconds": gate.get("elapsed_seconds"),
        "deliverables": envelope.get("deliverables"),
        "routing_audit": ra,
        "telemetry": tel,
        "content": envelope.get("executive_summary", ""),
    }


def _find_codex_executable() -> Optional[str]:
    override = os.environ.get("CODEX_EXECUTABLE")
    if override and os.path.isfile(override):
        return override
    which_hit = shutil.which("codex")
    if which_hit and os.path.isfile(which_hit):
        return which_hit

    if os.name == "nt":
        prog_files = os.environ.get("ProgramFiles", r"C:\Program Files")
        win_apps = glob.glob(os.path.join(prog_files, "WindowsApps", "OpenAI.Codex_*", "app", "resources", "codex.exe"))
        if win_apps:
            win_apps.sort(reverse=True)
            return win_apps[0]
        try:
            ps_out = subprocess.check_output(
                [
                    "powershell.exe",
                    "-NoProfile",
                    "-Command",
                    "(Get-AppxPackage OpenAI.Codex | Sort-Object Version -Descending | Select-Object -First 1).InstallLocation",
                ],
                stderr=subprocess.DEVNULL,
                timeout=5,
                text=True,
            ).strip()
            if ps_out:
                candidate = os.path.join(ps_out, "app", "resources", "codex.exe")
                if os.path.isfile(candidate):
                    return candidate
        except Exception:
            pass
    elif sys.platform == "darwin":
        mac_app = "/Applications/Codex.app/Contents/Resources/codex"
        if os.path.isfile(mac_app):
            return mac_app
    return None


def _run_codex_exec(
    base_url: str,
    prompt: str,
    workspace_dir: str,
    explicit_model: Optional[str] = None,
    permission_mode: str = "auto-review",
    timeout_s: int = 300,
) -> Dict[str, Any]:
    if explicit_model:
        explicit_model = resolve_whitelist_model(explicit_model).canonical_id

    perm_flags: List[str]
    if permission_mode == "read-only":
        perm_flags = ["-s", "read-only"]
    elif permission_mode == "workspace-write":
        perm_flags = ["-s", "workspace-write"]
    else:
        permission_mode = "auto-review"
        perm_flags = ["--approve-for-me"]

    model = explicit_model or _resolve_default_whitelisted_model()
    task_id = TRACKER.start_task(
        kind="codex",
        title=prompt,
        requested_model=model,
        workspace_dir=workspace_dir,
        permission_mode=permission_mode,
    )

    codex_exe = _find_codex_executable()
    if not codex_exe:
        err = "未在本机找到 codex 可执行文件（既不在 PATH 中，也未检测到桌面版内置 CLI）。"
        TRACKER.finish_task(task_id, ok=False, error=err)
        return {"ok": False, "task_id": task_id, "error": err}
    if not os.path.isdir(workspace_dir):
        err = f"workspace_dir 目录不存在: {workspace_dir}"
        TRACKER.finish_task(task_id, ok=False, error=err)
        return {"ok": False, "task_id": task_id, "error": err}

    def _invoke_streaming(target_model: str) -> Tuple[int, str, str, str]:
        wire_slug = PROFILE_STORE.get(resolve_whitelist_model(target_model).canonical_id).wire_model_slug
        fd, last_msg_path = tempfile.mkstemp(prefix="ccswitch_codex_msg_", suffix=".txt")
        os.close(fd)
        try:
            cmd = [
                codex_exe,
                "exec",
                "--skip-git-repo-check",
                "--ephemeral",
                "--color",
                "never",
                *perm_flags,
                "-C",
                workspace_dir,
                "-o",
                last_msg_path,
                "-m",
                wire_slug,
                "-",
            ]
            env = os.environ.copy()
            env["NO_PROXY"] = "127.0.0.1,localhost"
            env["no_proxy"] = "127.0.0.1,localhost"

            TRACKER.add_step(
                task_id,
                f"启动 Codex 引擎 (模式: {permission_mode}, 模型: {wire_slug})",
                current_action=f"Codex 正在初始化并连接 {wire_slug}...",
            )
            proc = subprocess.Popen(
                cmd,
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                env=env,
            )
            assert proc.stdin is not None
            proc.stdin.write(prompt.encode("utf-8"))
            proc.stdin.close()

            stderr_lines: List[str] = []
            stdout_chunks: List[bytes] = []

            def _read_stdout() -> None:
                assert proc.stdout is not None
                stdout_chunks.append(proc.stdout.read())

            def _read_stderr() -> None:
                assert proc.stderr is not None
                expect_cmd_next = False
                for raw_line in iter(proc.stderr.readline, b""):
                    line = raw_line.decode("utf-8", errors="replace").rstrip()
                    stderr_lines.append(line)
                    s = line.strip()
                    if not s:
                        continue
                    if s == "exec":
                        expect_cmd_next = True
                        continue
                    if expect_cmd_next:
                        expect_cmd_next = False
                        TRACKER.add_step(
                            task_id,
                            f"Codex 执行命令: {s[:130]}",
                            detail=s,
                            current_action=f"正在执行: {s[:110]}",
                        )
                    elif s.startswith(("succeeded in ", "exited ")):
                        TRACKER.add_step(task_id, f"命令结果: {s[:120]}")
                    elif s.startswith(("apply_patch", "patch")):
                        TRACKER.add_step(task_id, f"Codex 修改文件: {s[:120]}")
                    elif s == "codex":
                        TRACKER.update_task(task_id, current_action="Codex 正在生成回复...")

            t_out = threading.Thread(target=_read_stdout, daemon=True)
            t_err = threading.Thread(target=_read_stderr, daemon=True)
            t_out.start()
            t_err.start()

            try:
                proc.wait(timeout=timeout_s)
            except subprocess.TimeoutExpired:
                proc.kill()
                raise

            t_out.join(timeout=3)
            t_err.join(timeout=3)

            last_msg = ""
            if os.path.exists(last_msg_path):
                with open(last_msg_path, "r", encoding="utf-8", errors="replace") as f:
                    last_msg = f.read().strip()

            out_txt = b"".join(stdout_chunks).decode("utf-8", errors="replace")
            err_txt = "\n".join(stderr_lines)
            return proc.returncode, last_msg, out_txt, err_txt
        finally:
            try:
                os.remove(last_msg_path)
            except OSError:
                pass

    t0 = time.time()
    fallback_from: Optional[str] = None
    try:
        rc, last_msg, out_txt, err_txt = _invoke_streaming(model)
        combined_err = f"{out_txt}\n{err_txt}"
        if rc != 0 and ("No available channel" in combined_err or "503" in combined_err):
            # Strict upward step-up only!
            cur_rank = resolve_whitelist_model(model).rank
            sel = ROUTER.select_for_initial_or_channel_fault(
                requested_model=model,
                current_rank=cur_rank,
                expected_steps=2,
                remaining_steps=2,
                allow_host_rank20=False,
                excluded_channels={resolve_whitelist_model(model).canonical_id},
            )
            if sel.kind == "EXTERNAL_CHANNEL":
                fallback_from = model
                model = sel.canonical_model
                TRACKER.update_task(task_id, requested_model=model, fallback_from=fallback_from)
                rc, last_msg, out_txt, err_txt = _invoke_streaming(model)
    except Exception as exc:
        TRACKER.finish_task(task_id, ok=False, error=str(exc), fallback_from=fallback_from or "")
        raise

    elapsed_s = round(time.time() - t0, 2)
    final_output = last_msg or out_txt.strip()[-4000:]
    ok = rc == 0
    TRACKER.finish_task(
        task_id,
        ok=ok,
        actual_model=model,
        result_preview=final_output,
        error="" if ok else err_txt.strip()[-400:],
        fallback_from=fallback_from or "",
    )
    _sync_runtime_state_atomic(base_url)

    res: Dict[str, Any] = {
        "ok": ok,
        "task_id": task_id,
        "codex_executable": codex_exe,
        "model": model,
        "permission_mode": permission_mode,
        "permission_flags": perm_flags,
        "workspace_dir": workspace_dir,
        "exit_code": rc,
        "elapsed_seconds": elapsed_s,
        "final_message": final_output,
    }
    if fallback_from:
        res["fallback_from"] = fallback_from
    if not ok:
        res["stderr_tail"] = err_txt.strip()[-2000:]
    return res


_DISPATCH_INPUT_SCHEMA: Dict[str, Any] = {
    "type": "object",
    "properties": {
        "requested_model": {
            "type": "string",
            "enum": list(WHITELIST_ACCEPTED_INPUT_IDS),
            "description": "5-Model Whitelist target ('deepseek-v4-flash' [or 'deepseek-flash'], 'gpt-6.2-sol', 'gpt-6-astra', 'gpt-6.2-astra', 'gpt-6.3-astra').",
        },
        "model": {
            "type": "string",
            "enum": list(WHITELIST_ACCEPTED_INPUT_IDS),
            "description": "Alias for requested_model.",
        },
        "gear": {
            "type": "string",
            "enum": ["AUTO", "auto", "G0", "G1", "G2", "G3"],
            "description": "Quantized reasoning gear (Astra business tickets automatically lock to 'ultra').",
        },
        "allow_host_rank20": {
            "type": "boolean",
            "description": "Allow Rank 10 multi-step (>=5) fallback/escalation to Antigravity Rank 20 (Model='flash'). Pass false on quota-exhausted re-dispatch.",
        },
        "host_high_subagent_available": {
            "type": "boolean",
            "description": "Whether Antigravity Rank 60 high-tier subagent (Model='pro') quota is available; if false, Rank 60 forces ESCALATE_TO_MASTER_SELF.",
        },
        "resume_context": {
            "type": "object",
            "description": "Handover context (`verified_facts`, `failed_attempts_log`, `evidence_anchors`) when re-dispatching after a Rank 20 host handoff.",
        },
        "corpus_snapshot_id": {
            "type": "string",
            "description": "Optional frozen Layer-2 corpus snapshot ID.",
        },
        "execution_guard": {
            "type": "object",
            "description": "PRD v1.5.0 execution guardrails.",
            "properties": {
                "tool_allowlist": {"type": "array", "items": {"type": "string", "enum": list(ALL_FROZEN_TOOL_NAMES)}},
                "max_react_steps": {"type": "integer", "description": "Default 16."},
                "expected_steps": {"type": "integer"},
                "heavy_context_output": {"type": "boolean"},
                "schedule_policy": {
                    "type": "string",
                    "enum": ["REALTIME", "REALTIME_OR_OFFPEAK_QUEUE", "OFFPEAK_BATCH", "OFFPEAK_DEFER_IF_PEAK"],
                },
            },
        },
        "task_payload": {
            "type": "object",
            "description": "PRD v1.5.0 structured ticket payload.",
            "properties": {
                "objective": {"type": "string"},
                "working_tree_overrides": {"type": "object", "description": "Map of {rel_path: file_content} injected into Layer 3."},
                "entry_hints": {"type": "array", "items": {"type": "string"}},
                "acceptance_criteria": {"type": "array", "items": {"type": "string"}},
            },
        },
        "workspace_dir": {
            "type": "string",
            "description": "Absolute workspace root directory.",
        },
        "objective": {
            "type": "string",
            "description": "Flat convenience field for single-ticket objective.",
        },
        "tickets": {
            "type": "array",
            "description": "Optional batch of parallel sub-agent tickets sharing the same frozen corpus pool (Anchor-Then-Burst).",
            "items": {
                "type": "object",
                "properties": {
                    "objective": {"type": "string"},
                    "tool_allowlist": {"type": "array", "items": {"type": "string"}},
                    "entry_hints": {"type": "array", "items": {"type": "string"}},
                    "acceptance_criteria": {"type": "array", "items": {"type": "string"}},
                    "working_tree_overrides": {"type": "object"},
                    "complexity": {"type": "string", "enum": ["trivial", "standard", "hard"]},
                    "requires_reasoning": {"type": "boolean"},
                    "gear": {"type": "string", "enum": ["AUTO", "auto", "G0", "G1", "G2", "G3"]},
                    "max_react_steps": {"type": "integer"},
                    "expected_steps": {"type": "integer"},
                },
                "required": ["objective"],
            },
        },
        "auto_build_snapshot": {"type": "boolean"},
        "complexity": {"type": "string", "enum": ["trivial", "standard", "hard"]},
        "requires_reasoning": {"type": "boolean"},
        "tool_allowlist": {"type": "array", "items": {"type": "string", "enum": list(ALL_FROZEN_TOOL_NAMES)}},
        "entry_hints": {"type": "array", "items": {"type": "string"}},
        "acceptance_criteria": {"type": "array", "items": {"type": "string"}},
        "dirty_files": {"type": "array", "items": {"type": "string"}},
        "working_tree_overrides": {"type": "object"},
        "verification_phase_prompt": {"type": "string"},
        "max_react_steps": {"type": "integer"},
        "expected_steps": {"type": "integer"},
        "heavy_context_output": {"type": "boolean"},
        "max_output_tokens": {"type": "integer"},
        "schedule_policy": {
            "type": "string",
            "enum": ["REALTIME", "REALTIME_OR_OFFPEAK_QUEUE", "OFFPEAK_BATCH", "OFFPEAK_DEFER_IF_PEAK"],
        },
        "wire_dialect": {"type": "string", "enum": ["openai_compat", "vllm_native"]},
        "auto_escalate_on_stall": {"type": "boolean"},
        "job_id": {
            "type": "string",
            "description": "Attach to / poll an in-flight or completed background sub-agent `job_id` (`task_id`) returned by `RUNNING_ASYNC`—never spawn a duplicate ticket while a job is running.",
        },
        "cancel_job_id": {
            "type": "string",
            "description": "Cooperatively cancel a running background sub-agent `job_id`.",
        },
        "list_running_only": {
            "type": "boolean",
            "description": "If true, immediately list all active running background sub-agents, their `job_id`s, current ReAct step, and recently read files in 0ms.",
        },
        "sync_wait_s": {
            "type": "number",
            "description": "Seconds to wait synchronously before returning a `RUNNING_ASYNC` heartbeat with live file-reading progress (default 195s, max 240s, safely below host 300s MCP timeout).",
        },
        "force_new_duplicate": {
            "type": "boolean",
            "description": "Default false (auto-attaches to an identical already-running ticket instead of spawning duplicates).",
        },
        "base_url": {"type": "string"},
    },
}


TOOLS_SCHEMA: List[Dict[str, Any]] = [
    {
        "name": "ccswitch_open_monitor",
        "title": "CC Switch 监控台",
        "description": (
            "Open or refresh the live v1.5.0 'CC Switch 监控台' dashboard in the right auxiliary side pane "
            "showing the 5 Whitelisted External Channels, Host Takeover Card (Rank 20 / Rank 60), semantic SSE "
            "TTFT, breaker states, KV hit ratio, CoT load, and Saved USD."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "filter_status": {"type": "string", "enum": ["all", "running", "finished"]},
                "base_url": {"type": "string"},
            },
        },
        "_meta": {
            "ui": {
                "resourceUri": MONITOR_UI_URI,
                "visibility": ["model", "app"],
            },
            "com.google.antigravity/ui": {
                "entrypoints": [
                    {"type": "aux_pane", "title": "CC Switch 监控台", "hideFloatingComposer": True},
                    {"type": "global", "title": "CC Switch 监控台"},
                ]
            },
        },
    },
    {
        "name": "ccswitch_status_card",
        "title": "CC Switch 状态摘要卡",
        "description": (
            "Render a compact inline MCP App status card directly inside the conversation showing the "
            "5 Whitelisted Channels' breaker status, UTC 50% off-peak window, KV cache hit ratio, Saved USD, "
            "and a one-click button to open the side-pane monitor."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "base_url": {"type": "string"},
            },
        },
        "_meta": {
            "ui": {
                "resourceUri": CARD_UI_URI,
                "visibility": ["model", "app"],
            }
        },
    },
    {
        "name": "ccswitch_monitor_state",
        "title": "CC Switch Monitor Live State",
        "description": "App-only polling and control endpoint for the CC Switch Monitor UI.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "action": {
                    "type": "string",
                    "enum": [
                        "status",
                        "clear_finished",
                        "probe_channels",
                        "clear_corpus_pools",
                        "reset_breakers",
                        "clear_audit_logs",
                    ],
                },
                "base_url": {"type": "string"},
            },
        },
        "_meta": {
            "ui": {
                "visibility": ["app"],
            }
        },
    },
    {
        "name": "ccswitch_list_models",
        "description": (
            "List the 5 Whitelisted External Models (Rank 10 - Rank 55) and blocked gateway channels on "
            "CC Switch (default http://127.0.0.1:15721/v1), optionally running G0 SSE pings to measure TTFT."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "check_availability": {"type": "boolean"},
                "base_url": {"type": "string"},
            },
        },
    },
    {
        "name": "ccswitch_chat",
        "description": (
            "Single-turn call to one of the 5 Whitelisted CC Switch models over the Two-Stage Semantic SSE "
            "Watchdog with strict parameter sanitization and unidirectional fault escalation."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "prompt": {"type": "string"},
                "model": {"type": "string", "enum": list(WHITELIST_ACCEPTED_INPUT_IDS)},
                "system_prompt": {"type": "string"},
                "file_paths": {"type": "array", "items": {"type": "string"}},
                "max_tokens": {"type": "integer"},
                "gear": {"type": "string", "enum": ["AUTO", "auto", "G0", "G1", "G2", "G3"]},
                "corpus_snapshot_id": {"type": "string"},
                "wire_dialect": {"type": "string", "enum": ["openai_compat", "vllm_native"]},
                "base_url": {"type": "string"},
            },
            "required": ["prompt"],
        },
    },
    {
        "name": "ccswitch_panel",
        "description": (
            "Query 2 to 5 Whitelisted CC Switch models in parallel over SSE with the same prompt for "
            "heterogeneous comparison."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "prompt": {"type": "string"},
                "models": {
                    "type": "array",
                    "items": {"type": "string", "enum": list(WHITELIST_ACCEPTED_INPUT_IDS)},
                },
                "system_prompt": {"type": "string"},
                "file_paths": {"type": "array", "items": {"type": "string"}},
                "max_tokens": {"type": "integer"},
                "gear": {"type": "string", "enum": ["AUTO", "auto", "G0", "G1", "G2", "G3"]},
                "corpus_snapshot_id": {"type": "string"},
                "wire_dialect": {"type": "string", "enum": ["openai_compat", "vllm_native"]},
                "base_url": {"type": "string"},
            },
            "required": ["prompt", "models"],
        },
    },
    {
        "name": "ccswitch_explore_codebase",
        "description": (
            "Run a read-only autonomous codebase exploration & review loop over SSE on one of the 5 "
            "Whitelisted CC Switch models with unidirectional fault/capability escalation and 195s "
            "`RUNNING_ASYNC` (`job_id`) heartbeat continuation."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "prompt": {"type": "string"},
                "workspace_dir": {"type": "string"},
                "model": {"type": "string", "enum": list(WHITELIST_ACCEPTED_INPUT_IDS)},
                "max_steps": {"type": "integer"},
                "max_tokens": {"type": "integer"},
                "gear": {"type": "string", "enum": ["AUTO", "auto", "G0", "G1", "G2", "G3"]},
                "corpus_snapshot_id": {"type": "string"},
                "wire_dialect": {"type": "string", "enum": ["openai_compat", "vllm_native"]},
                "job_id": {
                    "type": "string",
                    "description": "Poll/continue waiting on a running background exploration `job_id` returned by `RUNNING_ASYNC`.",
                },
                "cancel_job_id": {"type": "string"},
                "sync_wait_s": {"type": "number"},
                "force_new_duplicate": {"type": "boolean"},
                "base_url": {"type": "string"},
            },
        },
    },
    {
        "name": "ccswitch_codex_exec",
        "description": (
            "Delegate a coding, refactoring, testing, or review task to the local Codex CLI (`codex exec`) "
            "using a whitelisted model (`permission_mode='auto-review'` default)."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "prompt": {"type": "string"},
                "workspace_dir": {"type": "string"},
                "permission_mode": {"type": "string", "enum": ["auto-review", "read-only", "workspace-write"]},
                "model": {"type": "string", "enum": list(WHITELIST_ACCEPTED_INPUT_IDS)},
                "timeout_s": {"type": "integer"},
                "base_url": {"type": "string"},
            },
            "required": ["prompt", "workspace_dir"],
        },
    },
    {
        "name": "ccswitch_corpus_snapshot",
        "description": (
            "Manage v1.5.0 Layer-2 3-Tier Cold-to-Hot Frozen Corpus Snapshots (Manuals/Headers -> Base Libs -> "
            "Business Src), LSM baseline compaction evaluation (`N_rem >= L_base / D`), and Two-Phase "
            "`Anchor-Then-Burst` KV pre-warming with sticky session routing."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "action": {
                    "type": "string",
                    "enum": ["build", "prewarm", "evaluate_compaction", "list", "delete", "clear"],
                },
                "workspace_dir": {"type": "string"},
                "corpus_snapshot_id": {"type": "string"},
                "remaining_tickets": {"type": "integer", "description": "Used with action='evaluate_compaction'."},
                "auto_compact": {"type": "boolean"},
                "snapshot_label": {"type": "string"},
                "include_paths": {"type": "array", "items": {"type": "string"}},
                "file_globs": {"type": "array", "items": {"type": "string"}},
                "dirty_files": {"type": "array", "items": {"type": "string"}},
                "image_paths": {"type": "array", "items": {"type": "string"}},
                "auto_extract_git_dirty": {"type": "boolean"},
                "prewarm": {"type": "boolean"},
                "model": {"type": "string", "enum": list(WHITELIST_ACCEPTED_INPUT_IDS)},
                "gear": {"type": "string", "enum": ["G0", "G1", "G2", "G3"]},
                "wire_dialect": {"type": "string", "enum": ["openai_compat", "vllm_native"]},
                "base_url": {"type": "string"},
            },
        },
    },
    {
        "name": "ccswitch_dispatch",
        "description": (
            "Primary v1.5.0 Master-Worker Sub-Agent Dispatcher across the 5 Whitelisted External Models "
            "(Rank 10 `deepseek-v4-flash` -> Rank 30 `gpt-6.2-sol` -> Rank 40/50/55 `Astra Ultra`) and "
            "Antigravity Host Handover Envelopes (Rank 20 `FAST_SUBAGENT` & Rank 60 `HIGH_SUBAGENT` / `MASTER_SELF`). "
            "Long multi-step tickets automatically emit `status='RUNNING_ASYNC'` at ~195s with `job_id` and live "
            "file-reading progress; pass `job_id` to continue waiting without spawning duplicate sub-agents."
        ),
        "inputSchema": _DISPATCH_INPUT_SCHEMA,
    },
    {
        "name": "ccswitch_dispatch_subagent",
        "description": (
            "Compatible alias for `ccswitch_dispatch` (v1.5.0 Master-Worker Sub-Agent & Anchor-Then-Burst Dispatcher)."
        ),
        "inputSchema": _DISPATCH_INPUT_SCHEMA,
    },
]


RESOURCES_LIST: List[Dict[str, Any]] = [
    {
        "uri": MONITOR_UI_URI,
        "name": "CC Switch 监控台",
        "description": "v1.5.0 五大白名单通道 + 反重力宿主接管遥测面板（语义 TTFT、滑窗熔断、KV 命中率、思考负载与净省账单）。",
        "mimeType": "text/html;profile=mcp-app",
        "_meta": {"ui": {"prefersBorder": False}},
    },
    {
        "uri": CARD_UI_URI,
        "name": "CC Switch 状态摘要卡",
        "description": "对话流内联紧凑五通道状态摘要卡（熔断器健康度、闲时五折窗口、KV 命中率与净省 USD）。",
        "mimeType": "text/html;profile=mcp-app",
        "_meta": {"ui": {"prefersBorder": False}},
    },
]


def _load_monitor_html() -> str:
    if os.path.isfile(MONITOR_HTML_PATH):
        with open(MONITOR_HTML_PATH, "r", encoding="utf-8") as f:
            return f.read()
    return "<!doctype html><html><body><p>Monitor UI file missing.</p></body></html>"


def _load_card_html() -> str:
    if os.path.isfile(CARD_HTML_PATH):
        with open(CARD_HTML_PATH, "r", encoding="utf-8") as f:
            return f.read()
    return "<!doctype html><html><body><p>Inline Card UI file missing.</p></body></html>"


def _execute_dispatch_tool(args: Dict[str, Any], base_url: str) -> Dict[str, Any]:
    """Unified handler for `ccswitch_dispatch` and `ccswitch_dispatch_subagent` (PRD Section 6.1)."""
    non_err_statuses = {
        "PASS",
        "RUNNING_ASYNC",
        "ACTIVE_JOBS_SNAPSHOT",
        "CANCEL_SIGNALLED",
        "CANCELLED",
        "DEFERRED_OFFPEAK_QUEUE",
        "ESCALATE_TO_ANTIGRAVITY_FAST_SUBAGENT",
        "ESCALATE_TO_ANTIGRAVITY_HIGH_SUBAGENT",
        "ESCALATE_TO_MASTER_SELF",
    }

    if bool(args.get("list_running_only", False)):
        running = TRACKER.list_running_tasks()
        snap_out = {
            "protocol_version": "1.5",
            "ok": True,
            "status": "ACTIVE_JOBS_SNAPSHOT",
            "running_count": len(running),
            "running_jobs": [_format_task_live_progress(t) for t in running],
        }
        return {
            "content": [{"type": "text", "text": json.dumps(snap_out, ensure_ascii=False, indent=2)}],
            "isError": False,
        }

    cancel_jid = str(args.get("cancel_job_id") or "").strip()
    if cancel_jid:
        c_res = DISPATCH_JOBS.cancel_job(cancel_jid, TRACKER)
        return {
            "content": [{"type": "text", "text": json.dumps(c_res, ensure_ascii=False, indent=2)}],
            "isError": not bool(c_res.get("ok")),
        }

    poll_jid = str(args.get("job_id") or "").strip()
    if poll_jid:
        env_poll = DISPATCH_JOBS.wait_or_handoff(
            job_id=poll_jid,
            sync_wait_s=args.get("sync_wait_s"),
            poll_tool_name="ccswitch_dispatch",
            tracker=TRACKER,
        )
        return {
            "content": [{"type": "text", "text": json.dumps(env_poll, ensure_ascii=False, indent=2)}],
            "isError": env_poll.get("status") not in non_err_statuses,
        }

    exec_guard = args.get("execution_guard") if isinstance(args.get("execution_guard"), dict) else {}
    task_payload = args.get("task_payload") if isinstance(args.get("task_payload"), dict) else {}

    requested_model = args.get("requested_model") or args.get("model") or "deepseek-v4-flash"
    # AC 1: Immediate 5-Model Whitelist check!
    init_spec = resolve_whitelist_model(str(requested_model))

    workspace_dir = str(args.get("workspace_dir") or os.getcwd())
    tickets_arg = args.get("tickets")
    objective_arg = task_payload.get("objective") if task_payload.get("objective") is not None else args.get("objective")

    if not tickets_arg and not objective_arg:
        return {
            "content": [
                {
                    "type": "text",
                    "text": (
                        "Provide either 'task_payload.objective' / 'objective', 'tickets' array, "
                        "'job_id' (to poll a running background sub-agent), or 'list_running_only=true'."
                    ),
                }
            ],
            "isError": True,
        }

    snap_id = args.get("corpus_snapshot_id")
    dialect = str(args.get("wire_dialect") or "openai_compat")
    shared_gear = args.get("gear") or "AUTO"
    allow_rank20 = bool(args.get("allow_host_rank20", True))
    high_sub_avail = bool(args.get("host_high_subagent_available", True))
    resume_ctx = args.get("resume_context") if isinstance(args.get("resume_context"), dict) else None

    tool_allowlist = exec_guard.get("tool_allowlist") if "tool_allowlist" in exec_guard else args.get("tool_allowlist")
    max_steps = int(exec_guard.get("max_react_steps") or args.get("max_react_steps") or 16)
    exp_steps_raw = exec_guard.get("expected_steps") if "expected_steps" in exec_guard else args.get("expected_steps")
    exp_steps = int(exp_steps_raw) if exp_steps_raw is not None else None
    heavy_ctx = bool(
        exec_guard.get("heavy_context_output")
        if "heavy_context_output" in exec_guard
        else args.get("heavy_context_output", False)
    )
    sched_policy = str(exec_guard.get("schedule_policy") or args.get("schedule_policy") or "REALTIME")
    wt_overrides = (
        task_payload.get("working_tree_overrides")
        if isinstance(task_payload.get("working_tree_overrides"), dict)
        else (args.get("working_tree_overrides") if isinstance(args.get("working_tree_overrides"), dict) else None)
    )
    entry_hints = task_payload.get("entry_hints") if "entry_hints" in task_payload else args.get("entry_hints")
    acc_criteria = (
        task_payload.get("acceptance_criteria")
        if "acceptance_criteria" in task_payload
        else args.get("acceptance_criteria")
    )

    if not snap_id and bool(args.get("auto_build_snapshot", False)) and os.path.isdir(workspace_dir):
        built = CORPUS_MGR.build_snapshot(
            workspace_dir=workspace_dir,
            snapshot_label="auto_pool",
            dirty_files=args.get("dirty_files"),
        )
        snap_id = built["corpus_snapshot_id"]

    # Single-ticket dispatch (managed via `DISPATCH_JOBS` with 195s `RUNNING_ASYNC` heartbeat + auto-dedup!)
    eff_url, eff_key, _tmode = _resolve_gateway_target(base_url)
    sync_wait_arg = args.get("sync_wait_s")
    force_dup = bool(args.get("force_new_duplicate", False))

    if not tickets_arg:
        def _single_runner(pre_tid: str, cancel_ev: threading.Event) -> Dict[str, Any]:
            return run_master_worker_ticket(
                base_url=eff_url,
                workspace_dir=workspace_dir,
                objective=str(objective_arg),
                base_exec_explorer_fn=_exec_explorer_tool,
                corpus_mgr=CORPUS_MGR,
                tracker=TRACKER,
                router=ROUTER,
                profile_store=PROFILE_STORE,
                api_key=eff_key,
                explicit_model=str(requested_model),
                default_model=init_spec.canonical_id,
                corpus_snapshot_id=snap_id,
                explicit_gear=str(shared_gear),
                complexity=args.get("complexity") or "standard",
                requires_reasoning=bool(args.get("requires_reasoning", True)),
                wire_dialect=dialect,
                tool_allowlist=tool_allowlist,
                entry_hints=entry_hints,
                acceptance_criteria=acc_criteria,
                dirty_files=args.get("dirty_files"),
                working_tree_overrides=wt_overrides,
                verification_phase_prompt=args.get("verification_phase_prompt"),
                max_react_steps=max_steps,
                expected_steps=exp_steps,
                heavy_context_output=heavy_ctx,
                allow_host_rank20=allow_rank20,
                host_high_subagent_available=high_sub_avail,
                resume_context=resume_ctx,
                queued_similar_tickets=1,
                max_output_tokens=int(args["max_output_tokens"]) if args.get("max_output_tokens") else None,
                schedule_policy=sched_policy,
                auto_escalate_on_stall=bool(args.get("auto_escalate_on_stall", True)),
                on_state_change_cb=lambda: _sync_runtime_state_atomic(base_url),
                audit_logger=AUDIT_LOGGER,
                preallocated_task_id=pre_tid,
                cancel_event=cancel_ev,
            )

        jid, deduped = DISPATCH_JOBS.submit_or_attach(
            kind="subagent",
            workspace_dir=workspace_dir,
            canonical_model=init_spec.canonical_id,
            title_or_objective=str(objective_arg),
            group_label=f"子代理工单 · Rank {init_spec.rank}",
            tracker=TRACKER,
            runner_fn=_single_runner,
            force_new_duplicate=force_dup,
            preallocate_tracker_card=True,
        )
        env = DISPATCH_JOBS.wait_or_handoff(
            job_id=jid,
            sync_wait_s=sync_wait_arg,
            poll_tool_name="ccswitch_dispatch",
            tracker=TRACKER,
            deduplicated_attach=deduped,
        )
        return {
            "content": [{"type": "text", "text": json.dumps(env, ensure_ascii=False, indent=2)}],
            "isError": env.get("status") not in non_err_statuses,
        }

    # Multi-ticket Two-Phase `Anchor-Then-Burst` execution (also protected by `DISPATCH_JOBS` 195s handoff)!
    ticket_list = list(tickets_arg)[:8]
    batch_sig = " || ".join(str(t.get("objective") or "")[:80] for t in ticket_list)

    def _batch_runner(_batch_jid: str, cancel_ev: threading.Event) -> Dict[str, Any]:
        m_count = len(ticket_list)
        anchor_report = None
        snap_rec = CORPUS_MGR.get_internal(snap_id) if snap_id else None

        if snap_rec and init_spec.family == "deepseek" and m_count >= 2:
            pref_toks = int(snap_rec["estimated_prefix_tokens"])
            if pref_toks >= PREWARM_DEFAULT_MIN_TOKENS or bool(args.get("force_prewarm", False)):
                anchor_dec = route_reasoning_gear(
                    TaskProfile(
                        prefix_tokens=pref_toks,
                        complexity=args.get("complexity") or "standard",
                        requires_reasoning=bool(args.get("requires_reasoning", True)),
                        expected_react_steps=exp_steps or 4,
                        queued_similar_tickets=m_count,
                        corpus_snapshot_id=snap_id or "",
                    ),
                    explicit_gear=str(shared_gear),
                    warm_registry=WARM_REGISTRY,
                )
                anchor_report = CORPUS_MGR.ensure_anchor_prewarmed(
                    snapshot_id=snap_id,  # type: ignore[arg-type]
                    model=init_spec.canonical_id,
                    decision=anchor_dec,
                    wire_dialect=dialect,
                    base_url=eff_url,
                    api_key=eff_key,
                    profile_store=PROFILE_STORE,
                    include_frozen_tools=True,
                )

        is_non_sticky = bool(
            (snap_rec and snap_rec.get("non_sticky_key_pool"))
            or PROFILE_STORE.get(init_spec.canonical_id).non_sticky_key_pool
        )
        max_workers = 1 if is_non_sticky else min(8, m_count)
        batch_label = f"并发子代理集群 ({m_count} 工单 · {'串行防抖' if is_non_sticky else f'{max_workers}路并发'})"

        def _run_one(idx: int, item: Dict[str, Any]) -> Dict[str, Any]:
            t_gear = item.get("gear") or shared_gear
            item_ov = item.get("working_tree_overrides") if isinstance(item.get("working_tree_overrides"), dict) else wt_overrides
            return run_master_worker_ticket(
                base_url=eff_url,
                workspace_dir=workspace_dir,
                objective=str(item.get("objective") or f"Ticket #{idx + 1}"),
                base_exec_explorer_fn=_exec_explorer_tool,
                corpus_mgr=CORPUS_MGR,
                tracker=TRACKER,
                router=ROUTER,
                profile_store=PROFILE_STORE,
                api_key=eff_key,
                explicit_model=str(requested_model),
                default_model=init_spec.canonical_id,
                corpus_snapshot_id=snap_id,
                explicit_gear=str(t_gear),
                complexity=item.get("complexity") or args.get("complexity") or "standard",
                requires_reasoning=bool(item.get("requires_reasoning", args.get("requires_reasoning", True))),
                wire_dialect=dialect,
                tool_allowlist=item.get("tool_allowlist") or tool_allowlist,
                entry_hints=item.get("entry_hints") or entry_hints,
                acceptance_criteria=item.get("acceptance_criteria") or acc_criteria,
                dirty_files=args.get("dirty_files"),
                working_tree_overrides=item_ov,
                max_react_steps=int(item.get("max_react_steps") or max_steps),
                expected_steps=int(item["expected_steps"]) if item.get("expected_steps") is not None else exp_steps,
                heavy_context_output=heavy_ctx,
                allow_host_rank20=allow_rank20,
                host_high_subagent_available=high_sub_avail,
                queued_similar_tickets=m_count,
                max_output_tokens=int(args["max_output_tokens"]) if args.get("max_output_tokens") else None,
                schedule_policy=sched_policy,
                auto_prewarm=False,
                auto_escalate_on_stall=bool(args.get("auto_escalate_on_stall", True)),
                group_label=batch_label,
                on_state_change_cb=lambda: _sync_runtime_state_atomic(base_url),
                audit_logger=AUDIT_LOGGER,
                cancel_event=cancel_ev,
            )

        envelopes: List[Dict[str, Any]] = []
        with concurrent.futures.ThreadPoolExecutor(max_workers=max_workers) as pool:
            futs = [pool.submit(_run_one, i, tk) for i, tk in enumerate(ticket_list)]
            for fut in futs:
                envelopes.append(fut.result())

        tot_hit = sum(int((e.get("telemetry") or {}).get("prompt_cache_hit_tokens") or 0) for e in envelopes)
        tot_miss = sum(int((e.get("telemetry") or {}).get("prompt_cache_miss_tokens") or 0) for e in envelopes)
        tot_saved = sum(float((e.get("telemetry") or {}).get("saved_usd") or 0.0) for e in envelopes)
        denom = tot_hit + tot_miss
        any_ok_or_ho = any(e.get("ok") or str(e.get("status", "")).startswith("ESCALATE_") for e in envelopes)
        batch_res = {
            "protocol_version": "1.5",
            "ok": any_ok_or_ho,
            "status": "PASS" if any_ok_or_ho else "FAIL",
            "corpus_snapshot_id": snap_id,
            "frozen_tools_hash": FROZEN_TOOLS_HASH,
            "anchor_prewarm": anchor_report,
            "batch_telemetry": {
                "ticket_count": len(envelopes),
                "concurrency_workers": max_workers,
                "non_sticky_serial_fallback": is_non_sticky,
                "prompt_cache_hit_tokens": tot_hit,
                "prompt_cache_miss_tokens": tot_miss,
                "batch_cache_hit_ratio": round(tot_hit / denom, 4) if denom > 0 else 0.0,
                "saved_usd": round(tot_saved, 6),
                "relay_pool_jitter_warning": any(
                    bool((e.get("telemetry") or {}).get("relay_pool_jitter_warning")) for e in envelopes
                ),
            },
            "results": envelopes,
        }
        _sync_runtime_state_atomic(base_url)
        return batch_res

    b_jid, b_dedup = DISPATCH_JOBS.submit_or_attach(
        kind="batch_subagent",
        workspace_dir=workspace_dir,
        canonical_model=init_spec.canonical_id,
        title_or_objective=batch_sig,
        group_label="并发子代理集群",
        tracker=TRACKER,
        runner_fn=_batch_runner,
        force_new_duplicate=force_dup,
        preallocate_tracker_card=False,
    )
    batch_out = DISPATCH_JOBS.wait_or_handoff(
        job_id=b_jid,
        sync_wait_s=sync_wait_arg,
        poll_tool_name="ccswitch_dispatch",
        tracker=TRACKER,
        deduplicated_attach=b_dedup,
    )
    return {
        "content": [{"type": "text", "text": json.dumps(batch_out, ensure_ascii=False, indent=2)}],
        "isError": batch_out.get("status") not in non_err_statuses,
    }


def _handle_tool_call(name: str, args: Dict[str, Any]) -> Dict[str, Any]:
    base_url = (args.get("base_url") or DEFAULT_BASE_URL).rstrip("/")

    if name == "ccswitch_open_monitor":
        snap = TRACKER.snapshot(base_url)
        if args.get("filter_status"):
            snap["initial_filter"] = args["filter_status"]
        _sync_runtime_state_atomic(base_url)
        summary = (
            f"CC Switch 监控台 v{SERVER_VERSION} 已就绪（路由: {'在线' if snap['router_reachable'] else '未连接'} | "
            f"五大白名单受控中 | 运行中: {snap['counts']['running']} | 已省: ${snap['kv_cache_summary']['saved_usd']:.4f}）。"
            + _format_running_workers_banner(snap.get("tasks") or [])
        )
        return {
            "content": [{"type": "text", "text": summary}],
            "structuredContent": snap,
            "isError": False,
        }

    if name == "ccswitch_status_card":
        snap = TRACKER.snapshot(base_url)
        _sync_runtime_state_atomic(base_url)
        kvs = snap.get("kv_cache_summary") or {}
        bw = snap.get("billing_window") or {}
        ratio_txt = (
            f"{float(kvs['overall_cache_hit_ratio']) * 100:.1f}%"
            if kvs.get("overall_cache_hit_ratio") is not None
            else "待采样"
        )
        summary = (
            f"CC Switch 状态卡 v{SERVER_VERSION}：路由{'在线' if snap['router_reachable'] else '未连接'} | "
            f"计费: {'闲时5折' if bw.get('is_offpeak') else '高峰原价'} | "
            f"KV命中: {ratio_txt} | 净省: ${float(kvs.get('saved_usd') or 0.0):.4f}。"
            + _format_running_workers_banner(snap.get("tasks") or [])
        )
        return {
            "content": [{"type": "text", "text": summary}],
            "structuredContent": snap,
            "isError": False,
        }

    if name == "ccswitch_monitor_state":
        action = str(args.get("action") or "status")
        if action == "clear_finished":
            TRACKER.clear_finished()
        elif action == "probe_channels":
            _run_full_channel_probe(base_url)
        elif action == "clear_corpus_pools":
            CORPUS_MGR.clear_all()
        elif action == "reset_breakers":
            ROUTER.reset_all()
        elif action == "clear_audit_logs":
            AUDIT_LOGGER.clear_log()
        snap = TRACKER.snapshot(base_url)
        _sync_runtime_state_atomic(base_url)
        return {
            "content": [{"type": "text", "text": json.dumps(snap, ensure_ascii=False)}],
            "structuredContent": snap,
            "isError": False,
        }

    if name == "ccswitch_list_models":
        check = bool(args.get("check_availability", False))
        codex_default = _get_codex_configured_model()
        if not check:
            catalog = _fetch_models(base_url)
            wl_only = [m for m in catalog if m.get("whitelisted")]
            blocked = [m for m in catalog if not m.get("whitelisted")]
            result: Dict[str, Any] = {
                "version": SERVER_VERSION,
                "base_url": base_url,
                "codex_configured_model": codex_default,
                "whitelist_models": wl_only,
                "blocked_non_whitelist_count": len(blocked),
                "blocked_non_whitelist_models": blocked,
            }
        else:
            probe_summary = _run_full_channel_probe(base_url)
            result = {
                "version": SERVER_VERSION,
                "base_url": base_url,
                "codex_configured_model": codex_default,
                **probe_summary,
            }
        active_running = [_format_task_live_progress(t) for t in TRACKER.list_running_tasks()]
        result["active_running_workers_count"] = len(active_running)
        result["active_running_workers"] = active_running
        return {
            "content": [{"type": "text", "text": json.dumps(result, ensure_ascii=False, indent=2)}],
            "isError": False,
        }

    if name == "ccswitch_chat":
        prompt = args.get("prompt")
        if not prompt:
            return {"content": [{"type": "text", "text": "Missing required parameter: 'prompt'"}], "isError": True}
        raw_model = str(args.get("model") or _resolve_default_whitelisted_model())
        spec = resolve_whitelist_model(raw_model)

        task_id = TRACKER.start_task(
            kind="chat",
            title=str(prompt),
            requested_model=spec.canonical_id,
        )
        try:
            full_prompt = _attach_files_to_prompt(str(prompt), args.get("file_paths"), task_id=task_id)
            TRACKER.add_step(task_id, f"发送 SSE 推理请求至 {spec.canonical_id}", current_action=f"等待 {spec.canonical_id} 首字响应...")
            res = _call_model_sse(
                base_url=base_url,
                model=spec.canonical_id,
                prompt=full_prompt,
                system_prompt=args.get("system_prompt"),
                max_tokens=int(args["max_tokens"]) if args.get("max_tokens") else None,
                gear=args.get("gear"),
                wire_dialect=str(args.get("wire_dialect") or "openai_compat"),
                corpus_snapshot_id=args.get("corpus_snapshot_id"),
            )
        except Exception as exc:
            TRACKER.finish_task(task_id, ok=False, error=str(exc))
            raise

        res["task_id"] = task_id
        act_m = str(res.get("actual_model") or res.get("final_model") or spec.canonical_id)
        ho_st = str(res.get("status") or "") if str(res.get("status") or "").startswith("ESCALATE_") else ""
        TRACKER.finish_task(
            task_id,
            ok=bool(res.get("ok")),
            actual_model=act_m,
            result_preview=str(res.get("content") or ""),
            error=str(res.get("error") or ""),
            usage=res.get("usage"),
            fallback_from=(spec.canonical_id if act_m != spec.canonical_id else ""),
            handover_status=ho_st,
        )
        TRACKER.update_task(
            task_id,
            gear=str(res.get("gear") or ""),
            pool_tag=str(res.get("pool_tag") or ""),
            corpus_snapshot_id=str(args.get("corpus_snapshot_id") or ""),
            kv_telemetry=res.get("kv_telemetry"),
        )
        _sync_runtime_state_atomic(base_url)
        return {
            "content": [{"type": "text", "text": json.dumps(res, ensure_ascii=False, indent=2)}],
            "isError": not bool(res.get("ok")) and not str(res.get("status", "")).startswith("ESCALATE_"),
        }

    if name == "ccswitch_panel":
        prompt = args.get("prompt")
        models = args.get("models") or []
        if not prompt or not models:
            return {
                "content": [{"type": "text", "text": "Both 'prompt' and non-empty 'models' list are required."}],
                "isError": True,
            }
        # Validate EVERY model against the 5-Model Whitelist BEFORE spawning threads (AC 1)!
        resolved_specs = [resolve_whitelist_model(str(m)) for m in models[:5]]

        full_prompt = _attach_files_to_prompt(str(prompt), args.get("file_paths"))
        max_tokens = int(args["max_tokens"]) if args.get("max_tokens") else None
        panel_density_guard = (
            "Output high-density, quantified engineering critiques, edge-case pitfalls, and concrete "
            "actionable fixes directly (skip restating the user's background text)."
        )
        raw_sys = (args.get("system_prompt") or "").strip()
        sys_prompt = f"{raw_sys}\n\n{panel_density_guard}".strip() if raw_sys else panel_density_guard
        gear_arg = args.get("gear")
        snap_id = args.get("corpus_snapshot_id")
        dialect_arg = str(args.get("wire_dialect") or "openai_compat")
        group_tag = f"多模型白名单会诊 ({len(resolved_specs)} 模型)"

        if snap_id and CORPUS_MGR.get_internal(snap_id):
            snap_rec = CORPUS_MGR.get_internal(snap_id)
            dec = route_reasoning_gear(
                TaskProfile(
                    prefix_tokens=int(snap_rec["estimated_prefix_tokens"]) if snap_rec else 0,
                    corpus_snapshot_id=snap_id,
                ),
                explicit_gear=gear_arg,
                warm_registry=WARM_REGISTRY,
            )
            if any(s.family == "deepseek" for s in resolved_specs):
                eff_p_url, eff_p_key, _ = _resolve_gateway_target(base_url)
                CORPUS_MGR.ensure_anchor_prewarmed(
                    snapshot_id=snap_id,
                    model="deepseek-v4-flash",
                    decision=dec,
                    wire_dialect=dialect_arg,
                    base_url=eff_p_url,
                    api_key=eff_p_key,
                    profile_store=PROFILE_STORE,
                    include_frozen_tools=False,
                )

        def _call_tracked(idx_slot: int, sp_item: Any) -> Dict[str, Any]:
            if idx_slot > 0 and sp_item.family in ("gpt_sol", "gpt_astra"):
                time.sleep(0.55 * idx_slot)
            m_id = sp_item.canonical_id
            tid = TRACKER.start_task(
                kind="panel",
                title=str(prompt),
                requested_model=m_id,
                group_label=group_tag,
            )
            try:
                TRACKER.add_step(tid, f"并发 SSE 请求模型 {m_id}", current_action=f"{m_id} 正在并行推理中...")
                r = _call_model_sse(
                    base_url=base_url,
                    model=m_id,
                    prompt=full_prompt,
                    system_prompt=sys_prompt,
                    max_tokens=max_tokens,
                    gear=gear_arg,
                    wire_dialect=dialect_arg,
                    corpus_snapshot_id=snap_id,
                    allow_escalation=False,
                    soft_total_deadline_s=270.0,
                    complexity="trivial" if sp_item.family == "gpt_sol" else "standard",
                    advisory_mode="panel",
                )
                r["task_id"] = tid
                TRACKER.finish_task(
                    tid,
                    ok=bool(r.get("ok")),
                    actual_model=str(r.get("actual_model") or m_id),
                    result_preview=str(r.get("content") or ""),
                    error=str(r.get("error") or ""),
                    usage=r.get("usage"),
                )
                TRACKER.update_task(
                    tid,
                    gear=str(r.get("gear") or ""),
                    pool_tag=str(r.get("pool_tag") or ""),
                    corpus_snapshot_id=str(snap_id or ""),
                    kv_telemetry=r.get("kv_telemetry"),
                )
                return r
            except Exception as exc:
                TRACKER.finish_task(tid, ok=False, error=str(exc))
                raise

        results: List[Dict[str, Any]] = []
        with concurrent.futures.ThreadPoolExecutor(max_workers=len(resolved_specs)) as pool:
            futs = [pool.submit(_call_tracked, idx, sp) for idx, sp in enumerate(resolved_specs)]
            for fut in futs:
                results.append(fut.result())

        _sync_runtime_state_atomic(base_url)
        any_ok = any(r.get("ok") for r in results)
        panel_payload: Dict[str, Any] = {
            "protocol_version": "1.5",
            "base_url": base_url,
            "status": "PASS" if any_ok else "ESCALATE_TO_MASTER_SELF",
            "results": results,
        }
        return {
            "content": [{"type": "text", "text": json.dumps(panel_payload, ensure_ascii=False, indent=2)}],
            "isError": False if panel_payload["status"] == "ESCALATE_TO_MASTER_SELF" else (not any_ok),
        }

    if name == "ccswitch_explore_codebase":
        exp_cancel_id = str(args.get("cancel_job_id") or "").strip()
        if exp_cancel_id:
            c_res = DISPATCH_JOBS.cancel_job(exp_cancel_id, TRACKER)
            return {
                "content": [{"type": "text", "text": json.dumps(c_res, ensure_ascii=False, indent=2)}],
                "isError": not bool(c_res.get("ok")),
            }
        exp_job_id = str(args.get("job_id") or "").strip()
        if exp_job_id:
            res_p = DISPATCH_JOBS.wait_or_handoff(
                job_id=exp_job_id,
                sync_wait_s=args.get("sync_wait_s"),
                poll_tool_name="ccswitch_explore_codebase",
                tracker=TRACKER,
            )
            return {
                "content": [{"type": "text", "text": json.dumps(res_p, ensure_ascii=False, indent=2)}],
                "isError": not res_p.get("ok", False) and not str(res_p.get("status", "")).startswith(("ESCALATE_", "RUNNING_")),
            }

        prompt = args.get("prompt")
        workspace_dir = args.get("workspace_dir")
        if not prompt or not workspace_dir:
            return {
                "content": [{"type": "text", "text": "Provide 'prompt' + 'workspace_dir', or 'job_id' to poll a running exploration job."}],
                "isError": True,
            }
        exp_spec = resolve_whitelist_model(str(args.get("model") or _resolve_default_whitelisted_model()))

        def _exp_runner(pre_tid: str, cancel_ev: threading.Event) -> Dict[str, Any]:
            return _run_explore_loop(
                base_url=base_url,
                workspace_dir=str(workspace_dir),
                prompt=str(prompt),
                explicit_model=exp_spec.canonical_id,
                max_steps=int(args.get("max_steps") or 8),
                max_tokens=int(args["max_tokens"]) if args.get("max_tokens") else None,
                gear=args.get("gear"),
                corpus_snapshot_id=args.get("corpus_snapshot_id"),
                wire_dialect=str(args.get("wire_dialect") or "openai_compat"),
                preallocated_task_id=pre_tid,
                cancel_event=cancel_ev,
            )

        e_jid, e_dedup = DISPATCH_JOBS.submit_or_attach(
            kind="subagent",
            workspace_dir=str(workspace_dir),
            canonical_model=exp_spec.canonical_id,
            title_or_objective=str(prompt),
            group_label="自主翻阅代理",
            tracker=TRACKER,
            runner_fn=_exp_runner,
            force_new_duplicate=bool(args.get("force_new_duplicate", False)),
            preallocate_tracker_card=True,
        )
        res = DISPATCH_JOBS.wait_or_handoff(
            job_id=e_jid,
            sync_wait_s=args.get("sync_wait_s"),
            poll_tool_name="ccswitch_explore_codebase",
            tracker=TRACKER,
            deduplicated_attach=e_dedup,
        )
        return {
            "content": [{"type": "text", "text": json.dumps(res, ensure_ascii=False, indent=2)}],
            "isError": not res.get("ok", False) and not str(res.get("status", "")).startswith(("ESCALATE_", "RUNNING_")),
        }

    if name == "ccswitch_codex_exec":
        prompt = args.get("prompt")
        workspace_dir = args.get("workspace_dir")
        if not prompt or not workspace_dir:
            return {"content": [{"type": "text", "text": "Both 'prompt' and 'workspace_dir' are required."}], "isError": True}
        res = _run_codex_exec(
            base_url=base_url,
            prompt=str(prompt),
            workspace_dir=str(workspace_dir),
            explicit_model=args.get("model"),
            permission_mode=str(args.get("permission_mode") or "auto-review"),
            timeout_s=int(args.get("timeout_s") or 300),
        )
        return {
            "content": [{"type": "text", "text": json.dumps(res, ensure_ascii=False, indent=2)}],
            "isError": not res.get("ok", False),
        }

    if name == "ccswitch_corpus_snapshot":
        action = str(args.get("action") or "build")
        if action == "list":
            pools = CORPUS_MGR.list_public()
            return {
                "content": [
                    {
                        "type": "text",
                        "text": json.dumps(
                            {
                                "ok": True,
                                "frozen_tools_hash": FROZEN_TOOLS_HASH,
                                "warm_pools": WARM_REGISTRY.snapshot_active(),
                                "total_snapshots": len(pools),
                                "snapshots": pools,
                            },
                            ensure_ascii=False,
                            indent=2,
                        ),
                    }
                ],
                "isError": False,
            }
        if action == "clear":
            removed = CORPUS_MGR.clear_all()
            return {"content": [{"type": "text", "text": json.dumps({"ok": True, "cleared_count": removed}, indent=2)}], "isError": False}
        if action == "delete":
            sid = str(args.get("corpus_snapshot_id") or "")
            if not sid:
                return {"content": [{"type": "text", "text": "corpus_snapshot_id is required for delete"}], "isError": True}
            deleted = CORPUS_MGR.delete_snapshot(sid)
            return {"content": [{"type": "text", "text": json.dumps({"ok": deleted, "corpus_snapshot_id": sid}, indent=2)}], "isError": not deleted}
        if action == "evaluate_compaction":
            sid = str(args.get("corpus_snapshot_id") or "")
            rem_t = int(args.get("remaining_tickets") or 1)
            verdict = CORPUS_MGR.evaluate_compaction(
                sid,
                remaining_tickets=rem_t,
                extra_dirty=args.get("dirty_files"),
                auto_compact=bool(args.get("auto_compact", False)),
            )
            return {"content": [{"type": "text", "text": json.dumps(verdict, ensure_ascii=False, indent=2)}], "isError": False}
        if action == "prewarm":
            sid = str(args.get("corpus_snapshot_id") or "")
            rec = CORPUS_MGR.get_internal(sid)
            if not rec:
                return {"content": [{"type": "text", "text": f"Unknown corpus_snapshot_id: {sid}"}], "isError": True}
            model_id = resolve_whitelist_model(str(args.get("model") or "deepseek-v4-flash")).canonical_id
            gear_code = str(args.get("gear") or "G2")
            dialect = str(args.get("wire_dialect") or "openai_compat")
            dec = route_reasoning_gear(
                TaskProfile(prefix_tokens=int(rec["estimated_prefix_tokens"]), corpus_snapshot_id=sid),
                explicit_gear=gear_code,
                warm_registry=WARM_REGISTRY,
            )
            eff_pw_url, eff_pw_key, _ = _resolve_gateway_target(base_url)
            anchor = CORPUS_MGR.ensure_anchor_prewarmed(
                snapshot_id=sid,
                model=model_id,
                decision=dec,
                wire_dialect=dialect,
                base_url=eff_pw_url,
                api_key=eff_pw_key,
                profile_store=PROFILE_STORE,
                include_frozen_tools=True,
                force=True,
            )
            _sync_runtime_state_atomic(base_url)
            return {"content": [{"type": "text", "text": json.dumps(anchor, ensure_ascii=False, indent=2)}], "isError": not anchor.get("ok", False)}

        ws_dir = str(args.get("workspace_dir") or "")
        if not ws_dir:
            return {"content": [{"type": "text", "text": "'workspace_dir' is required for action='build'"}], "isError": True}
        snap_pub = CORPUS_MGR.build_snapshot(
            workspace_dir=ws_dir,
            snapshot_label=str(args.get("snapshot_label") or ""),
            include_paths=args.get("include_paths"),
            file_globs=args.get("file_globs"),
            dirty_files=args.get("dirty_files"),
            image_paths=args.get("image_paths"),
            auto_extract_git_dirty=bool(args.get("auto_extract_git_dirty", True)),
        )
        if args.get("prewarm"):
            sid = snap_pub["corpus_snapshot_id"]
            model_id = resolve_whitelist_model(str(args.get("model") or "deepseek-v4-flash")).canonical_id
            gear_code = str(args.get("gear") or "G2")
            dialect = str(args.get("wire_dialect") or "openai_compat")
            dec = route_reasoning_gear(
                TaskProfile(prefix_tokens=int(snap_pub["estimated_prefix_tokens"]), corpus_snapshot_id=sid),
                explicit_gear=gear_code,
                warm_registry=WARM_REGISTRY,
            )
            eff_b_url, eff_b_key, _ = _resolve_gateway_target(base_url)
            snap_pub["anchor_prewarm"] = CORPUS_MGR.ensure_anchor_prewarmed(
                snapshot_id=sid,
                model=model_id,
                decision=dec,
                wire_dialect=dialect,
                base_url=eff_b_url,
                api_key=eff_b_key,
                profile_store=PROFILE_STORE,
                include_frozen_tools=True,
            )
        _sync_runtime_state_atomic(base_url)
        return {"content": [{"type": "text", "text": json.dumps(snap_pub, ensure_ascii=False, indent=2)}], "isError": False}

    if name in ("ccswitch_dispatch", "ccswitch_dispatch_subagent"):
        return _execute_dispatch_tool(args, base_url)

    return {"content": [{"type": "text", "text": f"Unknown tool: {name}"}], "isError": True}


def _read_message(stdin_buf: Any) -> Tuple[Optional[Dict[str, Any]], str]:
    while True:
        line = stdin_buf.readline()
        if not line:
            return None, "ndjson"
        stripped = line.strip()
        if not stripped:
            continue
        if stripped.lower().startswith(b"content-length:"):
            length = int(stripped.split(b":", 1)[1].strip())
            while True:
                hline = stdin_buf.readline()
                if not hline or hline in (b"\r\n", b"\n"):
                    break
            body = stdin_buf.read(length)
            if not body:
                return None, "lsp"
            return json.loads(body.decode("utf-8", errors="replace")), "lsp"
        return json.loads(stripped.decode("utf-8", errors="replace")), "ndjson"


def main() -> None:
    stdin_buf = sys.stdin.buffer
    stdout_buf = sys.stdout.buffer
    write_lock = threading.Lock()
    worker_pool = concurrent.futures.ThreadPoolExecutor(max_workers=20)

    def send_reply(msg_obj: Dict[str, Any], framing: str) -> None:
        encoded = json.dumps(msg_obj, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        with write_lock:
            if framing == "lsp":
                header = f"Content-Length: {len(encoded)}\r\n\r\n".encode("ascii")
                stdout_buf.write(header + encoded)
            else:
                stdout_buf.write(encoded + b"\n")
            stdout_buf.flush()

    def dispatch_request(msg: Dict[str, Any], framing: str) -> None:
        method = msg.get("method")
        req_id = msg.get("id")
        params = msg.get("params") or {}

        try:
            if method == "initialize":
                client_proto = str(params.get("protocolVersion") or "2025-03-26")
                proto = client_proto if client_proto in SUPPORTED_PROTOCOLS else "2025-03-26"
                send_reply(
                    {
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "result": {
                            "protocolVersion": proto,
                            "capabilities": {
                                "tools": {"listChanged": False},
                                "resources": {"listChanged": False},
                                "extensions": {
                                    "io.modelcontextprotocol/ui": {
                                        "mimeTypes": ["text/html;profile=mcp-app"]
                                    }
                                },
                            },
                            "serverInfo": {"name": "ccswitch", "version": SERVER_VERSION},
                        },
                    },
                    framing,
                )
            elif method == "ping":
                send_reply({"jsonrpc": "2.0", "id": req_id, "result": {}}, framing)
            elif method == "tools/list":
                send_reply({"jsonrpc": "2.0", "id": req_id, "result": {"tools": TOOLS_SCHEMA}}, framing)
            elif method == "resources/list":
                send_reply({"jsonrpc": "2.0", "id": req_id, "result": {"resources": RESOURCES_LIST}}, framing)
            elif method == "resources/read":
                uri = str(params.get("uri") or "")
                if uri == MONITOR_UI_URI:
                    send_reply(
                        {
                            "jsonrpc": "2.0",
                            "id": req_id,
                            "result": {
                                "contents": [
                                    {"uri": MONITOR_UI_URI, "mimeType": "text/html;profile=mcp-app", "text": _load_monitor_html()}
                                ]
                            },
                        },
                        framing,
                    )
                elif uri == CARD_UI_URI:
                    send_reply(
                        {
                            "jsonrpc": "2.0",
                            "id": req_id,
                            "result": {
                                "contents": [
                                    {"uri": CARD_UI_URI, "mimeType": "text/html;profile=mcp-app", "text": _load_card_html()}
                                ]
                            },
                        },
                        framing,
                    )
                else:
                    send_reply(
                        {"jsonrpc": "2.0", "id": req_id, "error": {"code": -32602, "message": f"Unknown resource URI: {uri}"}},
                        framing,
                    )
            elif method == "prompts/list":
                send_reply({"jsonrpc": "2.0", "id": req_id, "result": {"prompts": []}}, framing)
            elif method == "tools/call":
                tool_name = str(params.get("name") or "")
                tool_args = params.get("arguments") or {}
                try:
                    call_result = _handle_tool_call(tool_name, tool_args)
                except WhitelistValidationError as wve:
                    call_result = {
                        "content": [{"type": "text", "text": f"WHITELIST_BLOCKED: {wve}"}],
                        "isError": True,
                    }
                except Exception as exc:
                    call_result = {
                        "content": [{"type": "text", "text": f"CC Switch MCP tool error: {exc}"}],
                        "isError": True,
                    }
                send_reply({"jsonrpc": "2.0", "id": req_id, "result": call_result}, framing)
            else:
                send_reply(
                    {"jsonrpc": "2.0", "id": req_id, "error": {"code": -32601, "message": f"Method not found: {method}"}},
                    framing,
                )
        except Exception as exc:
            sys.stderr.write(f"[ccswitch-mcp] Request dispatch error: {exc}\n")
            sys.stderr.flush()

    while True:
        try:
            msg, framing_mode = _read_message(stdin_buf)
        except Exception as exc:
            sys.stderr.write(f"[ccswitch-mcp] Failed to parse message: {exc}\n")
            sys.stderr.flush()
            continue
        if msg is None:
            break
        if "id" not in msg:
            continue
        worker_pool.submit(dispatch_request, msg, framing_mode)

    worker_pool.shutdown(wait=False)


if __name__ == "__main__":
    main()
