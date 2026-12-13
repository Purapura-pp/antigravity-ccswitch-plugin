#!/usr/bin/env python3
"""
CC Switch Local Router, Codex Toolchain, DeepSeek-V4.1-Flash Prefix-Cache Gearbox &
Live Native MCP Apps Server (v1.4.0).

Zero-dependency (pure Python stdlib) multithreaded Model Context Protocol (MCP) server
with bundled MCP App UI (`ui://ccswitch/monitor.html`) for real-time side-pane monitoring
of active models, G0-G3 reasoning gears, KV cache hit health, frozen corpus snapshots,
autonomous Master-Worker sub-agents, and Codex CLI executions.
"""

import concurrent.futures
import fnmatch
import glob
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
from typing import Any, Dict, List, Optional, Tuple

SERVER_DIR = os.path.dirname(os.path.abspath(__file__))
if SERVER_DIR not in sys.path:
    sys.path.insert(0, SERVER_DIR)

from deepseek_scheduler import (  # noqa: E402
    ALL_FROZEN_TOOL_NAMES,
    CorpusSnapshotManager,
    FROZEN_TOOLS_HASH,
    FROZEN_WORKER_TOOLS,
    GearDecision,
    PREWARM_DEFAULT_MIN_TOKENS,
    TaskProfile,
    apply_gear_to_payload,
    extract_kv_telemetry,
    inspect_billing_window,
    post_chat_with_wire_fallback,
    route_reasoning_gear,
    run_master_worker_ticket,
)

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


def _resolve_state_file_path() -> str:
    # 1. Explicit env override (skip unexpanded template placeholders like `${PLUGIN_DATA}`)
    explicit = os.environ.get("CCSWITCH_STATE_FILE", "").strip()
    if explicit and "${" not in explicit:
        return explicit
    # 2. CLI `--data-dir=<dir>` passed from mcp_config.json (`--data-dir=${PLUGIN_DATA}`)
    for arg in sys.argv[1:]:
        if arg.startswith("--data-dir="):
            d_val = arg.split("=", 1)[1].strip()
            if d_val and "${" not in d_val:
                return os.path.join(d_val, "ccswitch_live_state.json")
    # 3. `PLUGIN_DATA` OS environment variable injected by Antigravity runtime
    pdata = os.environ.get("PLUGIN_DATA", "").strip()
    if pdata and "${" not in pdata:
        return os.path.join(pdata, "ccswitch_live_state.json")
    # 4. Fallback temp path
    return os.path.join(tempfile.gettempdir(), "antigravity_ccswitch_live_state.json")


STATE_FILE_PATH = _resolve_state_file_path()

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
        out_payload = {
            "tasks": trimmed,
            "channel_probe": self._last_channel_probe or disk_data.get("channel_probe"),
            "updated_at": now,
        }
        tmp_path = f"{self._state_path}.{os.getpid()}.{threading.get_ident()}.tmp"
        try:
            os.makedirs(os.path.dirname(self._state_path), exist_ok=True)
            with open(tmp_path, "w", encoding="utf-8") as f:
                json.dump(out_payload, f, ensure_ascii=False)
            os.replace(tmp_path, self._state_path)
        except Exception:
            try:
                if os.path.exists(tmp_path):
                    os.remove(tmp_path)
            except OSError:
                pass

    def start_task(
        self,
        kind: str,
        title: str,
        requested_model: str,
        workspace_dir: Optional[str] = None,
        group_label: Optional[str] = None,
        permission_mode: Optional[str] = None,
    ) -> str:
        task_id = f"task_{int(time.time() * 1000)}_{uuid.uuid4().hex[:6]}"
        now = time.time()
        record: Dict[str, Any] = {
            "task_id": task_id,
            "pid": os.getpid(),
            "kind": kind,
            "group_label": group_label or "",
            "title": (title or "").strip()[:140],
            "requested_model": requested_model or "auto",
            "actual_model": "",
            "fallback_from": "",
            "workspace_dir": workspace_dir or "",
            "permission_mode": permission_mode or "",
            "gear": "",
            "escalated_from": "",
            "pool_tag": "",
            "corpus_snapshot_id": "",
            "status": "running",
            "current_action": "已启动，正在连接 CC Switch 本地路由...",
            "started_at": now,
            "finished_at": None,
            "elapsed_seconds": 0.0,
            "steps": [],
            "usage": None,
            "kv_telemetry": None,
            "result_preview": "",
            "error": "",
        }
        with self._lock:
            self._local_tasks[task_id] = record
            disk = self._load_disk_state_unlocked()
            self._save_disk_state_unlocked(disk)
        return task_id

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
                del steps[:-self.MAX_STEPS_PER_TASK]
            if current_action is not None:
                t["current_action"] = current_action[:180]
            else:
                t["current_action"] = label[:180]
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
    ) -> None:
        now = time.time()
        with self._lock:
            t = self._local_tasks.get(task_id)
            if not t:
                return
            t["status"] = "done" if ok else "error"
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
            t["current_action"] = "执行完成" if ok else f"执行失败: {error[:80]}"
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
                k: v for k, v in disk_tasks.items() if v.get("status") == "running" and _is_pid_alive(int(v.get("pid") or 0))
            }
            self._save_disk_state_unlocked(disk)

    def snapshot(self, base_url: str) -> Dict[str, Any]:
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

        parsed_url = urllib.parse.urlparse(base_url)
        host = parsed_url.hostname or "127.0.0.1"
        port = parsed_url.port or 15721
        router_reachable = False
        try:
            with socket.create_connection((host, port), timeout=0.25):
                router_reachable = True
        except OSError:
            router_reachable = False

        running_count = sum(1 for t in tasks_list if t.get("status") == "running")
        done_count = sum(1 for t in tasks_list if t.get("status") == "done")
        error_count = sum(1 for t in tasks_list if t.get("status") in ("error", "interrupted"))

        tot_hit = 0
        tot_miss = 0
        tot_reasoning = 0
        tot_out = 0
        tot_cost = 0.0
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
                if kvt.get("relay_pool_jitter_warning"):
                    any_jitter = True
                if kvt.get("gateway_stripped_reasoning"):
                    any_stripped = True

        corpus_pools = CORPUS_MGR.list_public() if "CORPUS_MGR" in globals() else []
        if any(p.get("relay_pool_jitter_warning") for p in corpus_pools):
            any_jitter = True
        kv_denom = tot_hit + tot_miss
        overall_ratio = round(tot_hit / kv_denom, 4) if kv_denom > 0 else None

        return {
            "ok": True,
            "server_version": "1.4.0",
            "base_url": base_url,
            "router_reachable": router_reachable,
            "codex_configured_model": _get_codex_configured_model() or "",
            "billing_window": inspect_billing_window(),
            "kv_cache_summary": {
                "reported_tasks": reported_cnt,
                "prompt_cache_hit_tokens": tot_hit,
                "prompt_cache_miss_tokens": tot_miss,
                "overall_cache_hit_ratio": overall_ratio,
                "total_reasoning_tokens": tot_reasoning,
                "total_output_tokens": tot_out,
                "estimated_cost_usd": round(tot_cost, 6),
                "relay_pool_jitter_warning": any_jitter,
                "gateway_stripped_reasoning": any_stripped,
            },
            "corpus_pools": corpus_pools,
            "counts": {
                "total": len(tasks_list),
                "running": running_count,
                "done": done_count,
                "error": error_count,
            },
            "channel_probe": probe,
            "tasks": tasks_list,
            "server_time": now,
        }


TRACKER = LiveTaskTracker(STATE_FILE_PATH)


def _get_codex_configured_model() -> Optional[str]:
    cfg_path = os.path.expanduser("~/.codex/config.toml")
    if not os.path.exists(cfg_path):
        return None
    try:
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


def _http_json(
    method: str,
    url: str,
    payload: Optional[Dict[str, Any]] = None,
    timeout: float = 120.0,
) -> Tuple[int, Any]:
    parsed_url = urllib.parse.urlparse(url)
    host = parsed_url.hostname or "127.0.0.1"
    port = parsed_url.port or (443 if parsed_url.scheme == "https" else 80)
    try:
        with socket.create_connection((host, port), timeout=2.0):
            pass
    except OSError as exc:
        raise RuntimeError(
            f"无法连接到 CC Switch 本地路由 ({host}:{port})，请确认 CC Switch 已开启「本地路由」服务。({exc})"
        ) from exc

    data = None
    headers = {
        "Authorization": f"Bearer {DEFAULT_API_KEY}",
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
    status, data = _http_json("GET", f"{base_url}/models", timeout=15.0)
    if status >= 400:
        raise RuntimeError(f"GET {base_url}/models failed (HTTP {status}): {json.dumps(data, ensure_ascii=False)}")
    raw_list = data.get("models") if isinstance(data, dict) and "models" in data else (
        data.get("data") if isinstance(data, dict) and "data" in data else []
    )
    out = []
    for item in raw_list or []:
        if not isinstance(item, dict):
            continue
        model_id = item.get("slug") or item.get("id") or item.get("name")
        if model_id:
            out.append({
                "id": str(model_id),
                "display_name": item.get("display_name") or str(model_id),
                "context_window": item.get("context_window"),
            })
    return out


def _probe_single_model(base_url: str, model_id: str) -> Dict[str, Any]:
    t0 = time.time()
    try:
        status, data = _http_json(
            "POST",
            f"{base_url}/chat/completions",
            payload={
                "model": model_id,
                "messages": [{"role": "user", "content": "ping"}],
                "max_tokens": 16,
                "stream": False,
            },
            timeout=15.0,
        )
        elapsed_ms = int((time.time() - t0) * 1000)
        if 200 <= status < 300:
            upstream_model = data.get("model", model_id) if isinstance(data, dict) else model_id
            return {
                "id": model_id,
                "available": True,
                "status": status,
                "latency_ms": elapsed_ms,
                "upstream_model": upstream_model,
            }
        err_msg = ""
        if isinstance(data, dict):
            err_obj = data.get("error")
            if isinstance(err_obj, dict):
                err_msg = err_obj.get("message", "")
            else:
                err_msg = str(err_obj or data)
        return {
            "id": model_id,
            "available": False,
            "status": status,
            "latency_ms": elapsed_ms,
            "error": err_msg[:200],
        }
    except Exception as exc:
        elapsed_ms = int((time.time() - t0) * 1000)
        return {
            "id": model_id,
            "available": False,
            "status": 0,
            "latency_ms": elapsed_ms,
            "error": str(exc)[:200],
        }


def _run_full_channel_probe(base_url: str) -> Dict[str, Any]:
    models = _fetch_models(base_url)
    ids = [m["id"] for m in models if not m["id"].startswith("gpt-image-")]
    probes: List[Dict[str, Any]] = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:
        future_map = {pool.submit(_probe_single_model, base_url, mid): mid for mid in ids}
        for fut in concurrent.futures.as_completed(future_map):
            probes.append(fut.result())
    order = {mid: idx for idx, mid in enumerate(ids)}
    probes.sort(key=lambda x: order.get(x["id"], 999))
    online = [p["id"] for p in probes if p.get("available")]
    summary = {
        "probed_at": time.time(),
        "total_models": len(models),
        "online_models": online,
        "probe_details": probes,
    }
    TRACKER.set_channel_probe(summary)
    return summary


def _pick_first_online_model(base_url: str, exclude: Optional[str] = None) -> Optional[str]:
    try:
        catalog = [m["id"] for m in _fetch_models(base_url) if not m["id"].startswith("gpt-image-")]
    except Exception:
        catalog = []
    preferred = ["deepseek-flash", "deepseek-v4-pro", "deepseek-v4-flash", "gpt-5.5", "gpt-5.4"]
    ordered = [m for m in preferred if m in catalog and m != exclude] + [
        m for m in catalog if m not in preferred and m != exclude
    ]
    for candidate in ordered[:6]:
        p = _probe_single_model(base_url, candidate)
        if p.get("available"):
            return candidate
    return None


def _extract_responses_text(data: Dict[str, Any]) -> str:
    if isinstance(data.get("output_text"), str) and data["output_text"]:
        return data["output_text"]
    parts: List[str] = []
    for item in data.get("output", []) or []:
        if not isinstance(item, dict):
            continue
        for c in item.get("content", []) or []:
            if isinstance(c, dict) and isinstance(c.get("text"), str):
                parts.append(c["text"])
    return "\n".join(parts).strip()


def _call_model(
    base_url: str,
    model: str,
    prompt: str,
    system_prompt: Optional[str] = None,
    temperature: Optional[float] = None,
    max_tokens: Optional[int] = None,
    endpoint: str = "auto",
    timeout: float = 180.0,
    gear: Optional[str] = None,
    wire_dialect: str = "openai_compat",
    corpus_snapshot_id: Optional[str] = None,
) -> Dict[str, Any]:
    snap_rec = CORPUS_MGR.get_internal(corpus_snapshot_id) if corpus_snapshot_id else None
    prefix_toks = int(snap_rec["estimated_prefix_tokens"]) if snap_rec else (len(system_prompt or "") // 4)
    decision: Optional[GearDecision] = None
    if gear or snap_rec or ("deepseek" in (model or "").lower()):
        decision = route_reasoning_gear(
            TaskProfile(
                prefix_tokens=prefix_toks,
                requires_reasoning=(str(gear or "").upper() != "G0"),
                complexity="standard",
                expected_react_steps=1,
            ),
            explicit_gear=gear if (gear and gear.lower() != "auto") else None,
        )

    effective_max_tokens = int(max_tokens or (decision.recommended_max_tokens if decision else 8192))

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

    wire_adaptations: List[str] = []

    def _try_chat() -> Tuple[int, Any]:
        body: Dict[str, Any] = {
            "model": model,
            "messages": messages,
            "max_tokens": effective_max_tokens,
            "stream": False,
        }
        if decision:
            body = apply_gear_to_payload(
                body,
                decision=decision,
                model_id=model,
                wire_dialect=wire_dialect,
                explicit_max_tokens=max_tokens,
            )
        if temperature is not None:
            body["temperature"] = temperature
        st, dt, adapts = post_chat_with_wire_fallback(_http_json, base_url, body, timeout=timeout)
        wire_adaptations.extend(adapts)
        return st, dt

    def _try_responses() -> Tuple[int, Any]:
        input_items = []
        if system_prompt:
            input_items.append({"role": "developer", "content": system_prompt})
        input_items.append({"role": "user", "content": prompt})
        body: Dict[str, Any] = {
            "model": model,
            "input": input_items,
            "max_output_tokens": min(effective_max_tokens, 32768),
            "stream": False,
        }
        if temperature is not None:
            body["temperature"] = temperature
        return _http_json("POST", f"{base_url}/responses", payload=body, timeout=timeout)

    t0 = time.time()
    if endpoint == "responses":
        status, data = _try_responses()
        used_ep = "/responses"
    else:
        status, data = _try_chat()
        used_ep = "/chat/completions"
        if endpoint == "auto" and status in (400, 404, 405, 501) and not snap_rec:
            status2, data2 = _try_responses()
            if 200 <= status2 < 300:
                status, data, used_ep = status2, data2, "/responses"

    elapsed_s = round(time.time() - t0, 2)
    if not (200 <= status < 300):
        err_detail = json.dumps(data, ensure_ascii=False) if isinstance(data, dict) else str(data)
        return {
            "ok": False,
            "requested_model": model,
            "gear": decision.gear if decision else "",
            "pool_tag": decision.pool_tag if decision else "",
            "endpoint": used_ep,
            "status": status,
            "elapsed_seconds": elapsed_s,
            "error": err_detail,
        }

    text = ""
    reasoning_text = ""
    if used_ep == "/chat/completions" and isinstance(data, dict):
        choices = data.get("choices") or []
        if choices and isinstance(choices[0], dict):
            msg = choices[0].get("message") or {}
            text = msg.get("content") or ""
            reasoning_text = msg.get("reasoning_content") or msg.get("reasoning") or ""
    elif isinstance(data, dict):
        text = _extract_responses_text(data)

    usage_obj = data.get("usage") if isinstance(data, dict) else None
    c_det = (usage_obj or {}).get("completion_tokens_details") or {}
    r_toks = int(c_det.get("reasoning_tokens") or (usage_obj or {}).get("reasoning_tokens") or 0)
    stripped_reasoning = bool(r_toks > 0 and not reasoning_text)
    kv_tel = extract_kv_telemetry(
        usage_obj,
        gateway_stripped_reasoning=stripped_reasoning,
        expected_shared_cache=bool(snap_rec),
    )
    if snap_rec and corpus_snapshot_id:
        jitter = CORPUS_MGR.record_pool_hit_telemetry(
            corpus_snapshot_id, decision.gear if decision else "G2", kv_tel
        )
        kv_tel["relay_pool_jitter_warning"] = jitter
    if wire_adaptations:
        kv_tel["wire_adaptations"] = wire_adaptations

    return {
        "ok": True,
        "requested_model": model,
        "actual_model": data.get("model", model) if isinstance(data, dict) else model,
        "gear": decision.gear if decision else "",
        "pool_tag": decision.pool_tag if decision else "",
        "corpus_snapshot_id": corpus_snapshot_id or None,
        "endpoint": used_ep,
        "elapsed_seconds": elapsed_s,
        "content": text,
        "reasoning_content": reasoning_text,
        "usage": usage_obj,
        "kv_telemetry": kv_tel,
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


EXPLORER_TOOLS: List[Dict[str, Any]] = [
    {
        "type": "function",
        "function": {
            "name": "list_directory",
            "description": "List files and subdirectories at a relative path within the workspace.",
            "parameters": {
                "type": "object",
                "properties": {
                    "path": {
                        "type": "string",
                        "description": "Relative directory path inside workspace (use '.' for workspace root).",
                    }
                },
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "search_code",
            "description": "Search text or regex pattern across source files inside the workspace.",
            "parameters": {
                "type": "object",
                "properties": {
                    "query": {
                        "type": "string",
                        "description": "Substring or regular expression to search for.",
                    },
                    "path": {
                        "type": "string",
                        "description": "Optional relative subdirectory to narrow the search (default '.').",
                    },
                    "file_pattern": {
                        "type": "string",
                        "description": "Optional glob filter for filenames (e.g. '*.py', '*.ts').",
                    },
                },
                "required": ["query"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "read_file",
            "description": "Read numbered lines from a file inside the workspace.",
            "parameters": {
                "type": "object",
                "properties": {
                    "path": {
                        "type": "string",
                        "description": "Relative path of the file inside the workspace.",
                    },
                    "start_line": {
                        "type": "integer",
                        "description": "1-based start line (default 1).",
                    },
                    "end_line": {
                        "type": "integer",
                        "description": "1-based inclusive end line (default 200; max 300 lines per call).",
                    },
                },
                "required": ["path"],
            },
        },
    },
]


def _is_sensitive_filename(filename: str) -> bool:
    low = filename.lower()
    if low.endswith((".example", ".sample", ".template")):
        return False
    for pat in SENSITIVE_FILE_PATTERNS:
        if fnmatch.fnmatch(low, pat):
            return True
    return False


CORPUS_MGR = CorpusSnapshotManager(IGNORED_DIRS, _is_sensitive_filename)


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
) -> Dict[str, Any]:
    """
    Upgraded in v1.3.0 to run atop the Master-Worker Prefix-Cache & G0-G3 Gearbox engine
    while maintaining full backward-compatible output fields (`content`, `steps_used`, `usage`).
    """
    envelope = run_master_worker_ticket(
        base_url=base_url,
        workspace_dir=workspace_dir,
        objective=prompt,
        http_json_fn=_http_json,
        pick_online_model_fn=_pick_first_online_model,
        base_exec_explorer_fn=_exec_explorer_tool,
        corpus_mgr=CORPUS_MGR,
        tracker=TRACKER,
        explicit_model=explicit_model,
        default_model=_get_codex_configured_model(),
        corpus_snapshot_id=corpus_snapshot_id,
        explicit_gear=gear if (gear and gear.lower() != "auto") else None,
        complexity="standard",
        requires_reasoning=(str(gear or "").upper() != "G0"),
        wire_dialect=wire_dialect,
        tool_allowlist=["list_directory", "search_code", "read_file", "git_diff_status"],
        max_react_steps=max_steps,
        max_output_tokens=max_tokens,
        group_label="自主翻阅代理",
    )
    if not envelope.get("ok"):
        return envelope
    binding = envelope.get("cache_pool_binding") or {}
    gate = envelope.get("verification_gate") or {}
    tel = envelope.get("telemetry") or {}
    return {
        "ok": True,
        "task_id": envelope.get("task_id"),
        "status": envelope.get("status"),
        "requested_model": binding.get("model"),
        "actual_model": binding.get("model"),
        "gear": binding.get("gear"),
        "pool_tag": binding.get("pool_tag"),
        "escalated_from": binding.get("escalated_from"),
        "permission_policy": "strict_read_only_workspace_sandbox",
        "steps_used": gate.get("steps_consumed"),
        "elapsed_seconds": gate.get("elapsed_seconds"),
        "deliverables": envelope.get("deliverables"),
        "telemetry": tel,
        "usage": {
            "prompt_tokens": tel.get("prompt_tokens", 0),
            "completion_tokens": tel.get("total_output_tokens", 0),
            "total_tokens": tel.get("total_tokens", 0),
            "prompt_cache_hit_tokens": tel.get("prompt_cache_hit_tokens", 0),
            "prompt_cache_miss_tokens": tel.get("prompt_cache_miss_tokens", 0),
        },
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
    perm_flags: List[str]
    if permission_mode == "read-only":
        perm_flags = ["-s", "read-only"]
    elif permission_mode == "workspace-write":
        perm_flags = ["-s", "workspace-write"]
    else:
        permission_mode = "auto-review"
        perm_flags = ["--approve-for-me"]

    model = explicit_model or _get_codex_configured_model()
    task_id = TRACKER.start_task(
        kind="codex",
        title=prompt,
        requested_model=model or "codex-default",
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

    def _invoke_streaming(target_model: Optional[str]) -> Tuple[int, str, str, str]:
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
            ]
            if target_model:
                cmd.extend(["-m", target_model])
            cmd.append("-")

            env = os.environ.copy()
            env["NO_PROXY"] = "127.0.0.1,localhost"
            env["no_proxy"] = "127.0.0.1,localhost"

            TRACKER.add_step(
                task_id,
                f"启动 Codex 引擎 (模式: {permission_mode}, 模型: {target_model or 'default'})",
                current_action=f"Codex 正在初始化并连接 {target_model or 'default'}...",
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
                    elif s.startswith("apply_patch") or s.startswith("patch"):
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
        if rc != 0 and not explicit_model and ("No available channel" in combined_err or "503" in combined_err):
            TRACKER.add_step(task_id, f"默认模型 {model} 返回 503 无可用通道，正在自动测活切换...")
            alt = _pick_first_online_model(base_url, exclude=model)
            if alt:
                fallback_from = model
                model = alt
                TRACKER.update_task(task_id, requested_model=model, fallback_from=fallback_from or "")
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
        actual_model=model or "codex",
        result_preview=final_output,
        error="" if ok else err_txt.strip()[-400:],
        fallback_from=fallback_from or "",
    )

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


TOOLS_SCHEMA: List[Dict[str, Any]] = [
    {
        "name": "ccswitch_open_monitor",
        "title": "CC Switch 监控台",
        "description": (
            "Open or refresh the live 'CC Switch 监控台' dashboard in the right auxiliary side pane "
            "to inspect running & recent external models, sub-agent step traces, file accesses, and channel health."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "filter_status": {
                    "type": "string",
                    "enum": ["all", "running", "finished"],
                    "description": "Optional initial status filter.",
                },
                "base_url": {
                    "type": "string",
                    "description": "Optional override for CC Switch base URL.",
                },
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
            "Render a compact inline MCP App status card directly inside the conversation showing "
            "CC Switch router connectivity, DeepSeek UTC 50% off-peak window, KV prefix cache hit "
            "ratio bar, active frozen corpus pools, and a one-click button to open the full side-pane monitor."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "base_url": {
                    "type": "string",
                    "description": "Optional override for CC Switch base URL.",
                },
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
                    "enum": ["status", "clear_finished", "probe_channels", "clear_corpus_pools"],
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
            "List models available through the local CC Switch routing proxy "
            "(default http://127.0.0.1:15721/v1) and optionally probe which upstream "
            "model channels are currently online (HTTP 200 vs 503)."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "check_availability": {
                    "type": "boolean",
                    "description": "If true, concurrently pings models to verify which channels are online.",
                },
                "base_url": {
                    "type": "string",
                    "description": "Optional override for CC Switch base URL.",
                },
            },
        },
    },
    {
        "name": "ccswitch_chat",
        "description": (
            "Single-turn advisory call to a model routed through CC Switch (no autonomous tools; "
            "optionally attach specific files via file_paths). Tracked live in CC Switch 监控台."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "prompt": {"type": "string", "description": "Prompt or question to send."},
                "model": {"type": "string", "description": "Optional model ID."},
                "system_prompt": {"type": "string", "description": "Optional system instruction."},
                "file_paths": {
                    "type": "array",
                    "items": {"type": "string"},
                    "description": "Optional local file paths to attach.",
                },
                "max_tokens": {"type": "integer", "description": "Max completion tokens (auto-scaled by gear if omitted)."},
                "temperature": {"type": "number", "description": "Optional sampling temperature."},
                "gear": {
                    "type": "string",
                    "enum": ["auto", "G0", "G1", "G2", "G3"],
                    "description": "Quantized reasoning gear: G0 (chat/no-CoT), G1 (low/25), G2 (high/75), G3 (max/100).",
                },
                "corpus_snapshot_id": {
                    "type": "string",
                    "description": "Optional Layer-2 frozen corpus snapshot ID for 95%+ KV prefix cache hit.",
                },
                "wire_dialect": {
                    "type": "string",
                    "enum": ["openai_compat", "vllm_native"],
                    "description": "Wire format for reasoning_effort ('openai_compat' strings vs 'vllm_native' integers).",
                },
                "endpoint": {
                    "type": "string",
                    "enum": ["auto", "chat_completions", "responses"],
                    "description": "Wire API mode.",
                },
                "base_url": {"type": "string", "description": "Optional CC Switch base URL override."},
            },
            "required": ["prompt"],
        },
    },
    {
        "name": "ccswitch_panel",
        "description": (
            "Query 2 to 5 CC Switch models in parallel with the same prompt for multi-model comparison. "
            "Each model appears as its own live card in CC Switch 监控台."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "prompt": {"type": "string", "description": "Shared prompt sent to every listed model."},
                "models": {
                    "type": "array",
                    "items": {"type": "string"},
                    "description": "List of 2 to 5 model IDs.",
                },
                "system_prompt": {"type": "string"},
                "file_paths": {"type": "array", "items": {"type": "string"}},
                "max_tokens": {"type": "integer"},
                "gear": {
                    "type": "string",
                    "enum": ["auto", "G0", "G1", "G2", "G3"],
                    "description": "Optional reasoning gear applied across queried models.",
                },
                "corpus_snapshot_id": {
                    "type": "string",
                    "description": "Optional frozen corpus snapshot ID (automatically runs Anchor-Then-Burst pre-warm).",
                },
                "wire_dialect": {
                    "type": "string",
                    "enum": ["openai_compat", "vllm_native"],
                },
                "base_url": {"type": "string"},
            },
            "required": ["prompt", "models"],
        },
    },
    {
        "name": "ccswitch_explore_codebase",
        "description": (
            "Run an autonomous read-only codebase exploration & review loop using a CC Switch model. "
            "Grants the model strictly read-only tools (list_directory, search_code, read_file) confined "
            "to workspace_dir, streaming every step live to CC Switch 监控台."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "prompt": {
                    "type": "string",
                    "description": "Code review, bug investigation, or architecture analysis task.",
                },
                "workspace_dir": {
                    "type": "string",
                    "description": "Absolute path of the project root directory the model is allowed to inspect.",
                },
                "model": {
                    "type": "string",
                    "description": "Optional model ID (auto-falls back to an online channel if omitted and default is 503).",
                },
                "max_steps": {
                    "type": "integer",
                    "description": "Max tool-calling turns (default 8, max 15).",
                },
                "max_tokens": {
                    "type": "integer",
                    "description": "Max completion tokens per turn (auto-scaled to 65K-131K by gear if omitted).",
                },
                "gear": {
                    "type": "string",
                    "enum": ["auto", "G0", "G1", "G2", "G3"],
                    "description": "Quantized reasoning gear (default 'auto' with 4.08x KV cache defense).",
                },
                "corpus_snapshot_id": {
                    "type": "string",
                    "description": "Optional Layer-2 frozen corpus snapshot ID.",
                },
                "wire_dialect": {
                    "type": "string",
                    "enum": ["openai_compat", "vllm_native"],
                },
                "base_url": {
                    "type": "string",
                    "description": "Optional CC Switch base URL override.",
                },
            },
            "required": ["prompt", "workspace_dir"],
        },
    },
    {
        "name": "ccswitch_codex_exec",
        "description": (
            "Delegate a coding, refactoring, testing, or review task to the local Codex CLI (`codex exec`) "
            "using its full file & shell toolchain. Defaults to `permission_mode='auto-review'` "
            "(`--approve-for-me`, Codex Automatic Review inside the workspace-write sandbox) and streams "
            "live command steps to CC Switch 监控台."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "prompt": {
                    "type": "string",
                    "description": "Task instructions for the Codex agent.",
                },
                "workspace_dir": {
                    "type": "string",
                    "description": "Absolute path of the target working directory (`-C`).",
                },
                "permission_mode": {
                    "type": "string",
                    "enum": ["auto-review", "read-only", "workspace-write"],
                    "description": "Permission & sandbox policy (default 'auto-review').",
                },
                "model": {
                    "type": "string",
                    "description": "Optional model ID (`-m`).",
                },
                "timeout_s": {
                    "type": "integer",
                    "description": "Execution timeout in seconds (default 300).",
                },
                "base_url": {
                    "type": "string",
                    "description": "Optional CC Switch base URL override.",
                },
            },
            "required": ["prompt", "workspace_dir"],
        },
    },
    {
        "name": "ccswitch_corpus_snapshot",
        "description": (
            "Manage Layer-2 Cold-to-Hot Stratified Frozen Corpus Snapshots & Two-Phase 'Anchor-Then-Burst' "
            "KV prefix pre-warming for DeepSeek-V4.1-Flash (`deepseek-flash`). Isolates git dirty files "
            "into Layer-3 overrides while keeping clean git-HEAD baselines frozen in Layer-2, aligns "
            "64-token boundaries, and audits static reference images against the 295,936-pixel ViT floor."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "action": {
                    "type": "string",
                    "enum": ["build", "prewarm", "list", "delete", "clear"],
                    "description": "Snapshot lifecycle operation (default 'build').",
                },
                "workspace_dir": {
                    "type": "string",
                    "description": "Workspace root directory (required for 'build').",
                },
                "corpus_snapshot_id": {
                    "type": "string",
                    "description": "Target snapshot ID (required for 'prewarm' or 'delete').",
                },
                "snapshot_label": {
                    "type": "string",
                    "description": "Optional short tag embedded in the generated corpus_snapshot_id.",
                },
                "include_paths": {
                    "type": "array",
                    "items": {"type": "string"},
                    "description": "Optional subset of files/subdirectories to freeze into Layer 2.",
                },
                "file_globs": {
                    "type": "array",
                    "items": {"type": "string"},
                    "description": "Optional filename globs (e.g. ['*.py', '*.md', '*.h']).",
                },
                "dirty_files": {
                    "type": "array",
                    "items": {"type": "string"},
                    "description": "Actively edited files to isolate into Layer-3 overrides (auto-merged with git status).",
                },
                "image_paths": {
                    "type": "array",
                    "items": {"type": "string"},
                    "description": "Optional static reference diagrams/pinouts locked in Layer 2 (checked >= 295,936 px).",
                },
                "auto_extract_git_dirty": {
                    "type": "boolean",
                    "description": "Keep git-HEAD baseline in Layer 2 and move working-tree edits to Layer 3 (default true).",
                },
                "prewarm": {
                    "type": "boolean",
                    "description": "When action='build', immediately fire 1-token Anchor-Then-Burst pre-warm request.",
                },
                "model": {
                    "type": "string",
                    "description": "Target model for pre-warming (default 'deepseek-flash').",
                },
                "gear": {
                    "type": "string",
                    "enum": ["G0", "G1", "G2", "G3"],
                    "description": "Target reasoning gear pool to anchor (default 'G2').",
                },
                "wire_dialect": {
                    "type": "string",
                    "enum": ["openai_compat", "vllm_native"],
                },
                "base_url": {"type": "string"},
            },
        },
    },
    {
        "name": "ccswitch_dispatch_subagent",
        "description": (
            "Dispatch one or a parallel burst of Master-Worker sub-agent tickets (optimized for "
            "`deepseek-flash` / V4.1-Flash). Enforces frozen Layer-0 canonical tools + Runner-side "
            "`tool_allowlist`, quantized G0-G3 gearbox (`4.08x * E[K]` KV cache defense), Anchor-Then-Burst "
            "cold-prefix fence, lossless tool-tail supervisor convergence, dead-loop G2->G3 escalation, "
            "and returns stripped high-density Result Envelopes with KV cache hit telemetry."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "workspace_dir": {
                    "type": "string",
                    "description": "Absolute workspace root directory.",
                },
                "objective": {
                    "type": "string",
                    "description": "Single-ticket objective (omit when passing 'tickets' batch array).",
                },
                "tickets": {
                    "type": "array",
                    "description": "Optional batch of parallel sub-agent tickets sharing the same frozen corpus pool.",
                    "items": {
                        "type": "object",
                        "properties": {
                            "objective": {"type": "string"},
                            "tool_allowlist": {"type": "array", "items": {"type": "string"}},
                            "entry_hints": {"type": "array", "items": {"type": "string"}},
                            "acceptance_criteria": {"type": "array", "items": {"type": "string"}},
                            "complexity": {"type": "string", "enum": ["trivial", "standard", "hard"]},
                            "requires_reasoning": {"type": "boolean"},
                            "gear": {"type": "string", "enum": ["auto", "G0", "G1", "G2", "G3"]},
                            "max_react_steps": {"type": "integer"},
                        },
                        "required": ["objective"],
                    },
                },
                "corpus_snapshot_id": {
                    "type": "string",
                    "description": "Optional frozen Layer-2 snapshot ID (shared across single or batch tickets).",
                },
                "auto_build_snapshot": {
                    "type": "boolean",
                    "description": "Automatically build & anchor a workspace frozen snapshot before running batch tickets.",
                },
                "model": {
                    "type": "string",
                    "description": "Target model ID (defaults to 'deepseek-flash').",
                },
                "gear": {
                    "type": "string",
                    "enum": ["auto", "G0", "G1", "G2", "G3"],
                    "description": "Reasoning gear override (default 'auto' via 4.08x multi-step break-even router).",
                },
                "complexity": {
                    "type": "string",
                    "enum": ["trivial", "standard", "hard"],
                    "description": "Task complexity profile for automatic G0-G3 routing (default 'standard').",
                },
                "requires_reasoning": {
                    "type": "boolean",
                    "description": "Set false for pure extraction/JSON formatting to use G0 direct chat tier.",
                },
                "tool_allowlist": {
                    "type": "array",
                    "items": {
                        "type": "string",
                        "enum": list(ALL_FROZEN_TOOL_NAMES),
                    },
                    "description": "Subset of frozen tools permitted for this ticket (enforced locally by Runner).",
                },
                "entry_hints": {
                    "type": "array",
                    "items": {"type": "string"},
                    "description": "Optional starting file paths or symbols.",
                },
                "acceptance_criteria": {
                    "type": "array",
                    "items": {"type": "string"},
                    "description": "Optional verification criteria.",
                },
                "dirty_files": {
                    "type": "array",
                    "items": {"type": "string"},
                    "description": "Optional modified files to inject as Layer-3 live overrides.",
                },
                "verification_phase_prompt": {
                    "type": "string",
                    "description": "Optional Phase-2 verification prompt (triggers explicit mid-turn system drop_thinking GC).",
                },
                "max_react_steps": {
                    "type": "integer",
                    "description": "Max ReAct tool turns per ticket (default 12, max 24).",
                },
                "max_output_tokens": {
                    "type": "integer",
                    "description": "Max output tokens per turn (defaults to 65536 for G1/G2, 131072 for G3).",
                },
                "schedule_policy": {
                    "type": "string",
                    "enum": ["REALTIME", "OFFPEAK_DEFER_IF_PEAK"],
                    "description": "Execution timing policy relative to DeepSeek UTC 50% off-peak windows.",
                },
                "wire_dialect": {
                    "type": "string",
                    "enum": ["openai_compat", "vllm_native"],
                    "description": "Wire dialect ('openai_compat' default for CC Switch/Official API; 'vllm_native' for integer effort).",
                },
                "auto_escalate_on_stall": {
                    "type": "boolean",
                    "description": "Auto-escalate to G3 when circuit breaker trips on 2 identical tool faults (default true).",
                },
                "base_url": {"type": "string"},
            },
            "required": ["workspace_dir"],
        },
    },
]


RESOURCES_LIST: List[Dict[str, Any]] = [
    {
        "uri": MONITOR_UI_URI,
        "name": "CC Switch 监控台",
        "description": "实时查看 CC Switch 与 Codex 子代理正在调用的模型、G0-G3 档位、KV 缓存命中率、步骤进度与渠道健康状态。",
        "mimeType": "text/html;profile=mcp-app",
        "_meta": {
            "ui": {
                "prefersBorder": False,
            }
        },
    },
    {
        "uri": CARD_UI_URI,
        "name": "CC Switch 状态摘要卡",
        "description": "对话流内联紧凑状态卡（展示路由连通性、闲时五折计费窗口、KV 缓存命中率进度条与侧栏监控台快捷入口）。",
        "mimeType": "text/html;profile=mcp-app",
        "_meta": {
            "ui": {
                "prefersBorder": False,
            }
        },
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


def _handle_tool_call(name: str, args: Dict[str, Any]) -> Dict[str, Any]:
    base_url = (args.get("base_url") or DEFAULT_BASE_URL).rstrip("/")

    if name == "ccswitch_open_monitor":
        snap = TRACKER.snapshot(base_url)
        if args.get("filter_status"):
            snap["initial_filter"] = args["filter_status"]
        summary = (
            f"CC Switch 监控台已就绪（路由: {'在线' if snap['router_reachable'] else '未连接'} | "
            f"运行中任务: {snap['counts']['running']} | 已完成: {snap['counts']['done']}）。"
        )
        return {
            "content": [{"type": "text", "text": summary}],
            "structuredContent": snap,
            "isError": False,
        }

    if name == "ccswitch_status_card":
        snap = TRACKER.snapshot(base_url)
        kvs = snap.get("kv_cache_summary") or {}
        bw = snap.get("billing_window") or {}
        ratio_txt = (
            f"{float(kvs['overall_cache_hit_ratio']) * 100:.1f}%"
            if kvs.get("overall_cache_hit_ratio") is not None
            else "待采样"
        )
        summary = (
            f"CC Switch 状态卡：路由{'在线' if snap['router_reachable'] else '未连接'} | "
            f"计费: {'闲时5折' if bw.get('is_offpeak') else '高峰原价'} | "
            f"KV缓存命中率: {ratio_txt} | 冻结池: {len(snap.get('corpus_pools') or [])} 个。"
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
        snap = TRACKER.snapshot(base_url)
        return {
            "content": [{"type": "text", "text": json.dumps(snap, ensure_ascii=False)}],
            "structuredContent": snap,
            "isError": False,
        }

    if name == "ccswitch_list_models":
        check = bool(args.get("check_availability", False))
        codex_default = _get_codex_configured_model()
        if not check:
            models = _fetch_models(base_url)
            result: Dict[str, Any] = {
                "base_url": base_url,
                "codex_configured_model": codex_default,
                "total_models": len(models),
                "models": models,
            }
        else:
            probe_summary = _run_full_channel_probe(base_url)
            result = {
                "base_url": base_url,
                "codex_configured_model": codex_default,
                "total_models": probe_summary["total_models"],
                "online_models": probe_summary["online_models"],
                "probe_details": probe_summary["probe_details"],
            }
        return {
            "content": [{"type": "text", "text": json.dumps(result, ensure_ascii=False, indent=2)}],
            "isError": False,
        }

    if name == "ccswitch_chat":
        prompt = args.get("prompt")
        if not prompt:
            return {"content": [{"type": "text", "text": "Missing required parameter: 'prompt'"}], "isError": True}

        explicit_model = args.get("model")
        model = explicit_model or _get_codex_configured_model()
        catalog_ids: List[str] = []
        if not model:
            models = _fetch_models(base_url)
            if not models:
                return {"content": [{"type": "text", "text": f"No models at {base_url}/models"}], "isError": True}
            catalog_ids = [m["id"] for m in models if not m["id"].startswith("gpt-image-")]
            model = catalog_ids[0] if catalog_ids else models[0]["id"]

        task_id = TRACKER.start_task(
            kind="chat",
            title=str(prompt),
            requested_model=str(model),
        )
        try:
            full_prompt = _attach_files_to_prompt(str(prompt), args.get("file_paths"), task_id=task_id)
            TRACKER.add_step(task_id, f"发送推理请求至 {model}", current_action=f"等待 {model} 生成回复...")

            max_toks = int(args["max_tokens"]) if args.get("max_tokens") else None
            ep = str(args.get("endpoint") or "auto")
            gear_arg = args.get("gear")
            dialect_arg = str(args.get("wire_dialect") or "openai_compat")
            snap_id = args.get("corpus_snapshot_id")
            res = _call_model(
                base_url=base_url,
                model=str(model),
                prompt=full_prompt,
                system_prompt=args.get("system_prompt"),
                temperature=args.get("temperature"),
                max_tokens=max_toks,
                endpoint=ep,
                gear=gear_arg,
                wire_dialect=dialect_arg,
                corpus_snapshot_id=snap_id,
            )

            if not res.get("ok") and not explicit_model and res.get("status") in (502, 503, 504):
                original_model = str(model)
                TRACKER.add_step(task_id, f"{original_model} 返回 HTTP {res.get('status')}，正在自动测活回退...")
                alt = _pick_first_online_model(base_url, exclude=original_model)
                if alt:
                    TRACKER.update_task(
                        task_id,
                        requested_model=alt,
                        fallback_from=original_model,
                        current_action=f"已回退至 {alt}，等待推理响应...",
                    )
                    fb_res = _call_model(
                        base_url=base_url,
                        model=alt,
                        prompt=full_prompt,
                        system_prompt=args.get("system_prompt"),
                        temperature=args.get("temperature"),
                        max_tokens=max_toks,
                        endpoint=ep,
                        gear=gear_arg,
                        wire_dialect=dialect_arg,
                        corpus_snapshot_id=snap_id,
                    )
                    if fb_res.get("ok"):
                        fb_res["fallback_from"] = original_model
                        fb_res["fallback_reason"] = f"Upstream returned HTTP {res.get('status')} for {original_model}"
                        res = fb_res
        except Exception as exc:
            TRACKER.finish_task(task_id, ok=False, error=str(exc))
            raise

        res["task_id"] = task_id
        TRACKER.finish_task(
            task_id,
            ok=bool(res.get("ok")),
            actual_model=str(res.get("actual_model") or model),
            result_preview=str(res.get("content") or ""),
            error=str(res.get("error") or ""),
            usage=res.get("usage"),
            fallback_from=str(res.get("fallback_from") or ""),
        )
        TRACKER.update_task(
            task_id,
            gear=str(res.get("gear") or ""),
            pool_tag=str(res.get("pool_tag") or ""),
            corpus_snapshot_id=str(args.get("corpus_snapshot_id") or ""),
            kv_telemetry=res.get("kv_telemetry"),
        )
        return {
            "content": [{"type": "text", "text": json.dumps(res, ensure_ascii=False, indent=2)}],
            "isError": not res.get("ok", False),
        }

    if name == "ccswitch_panel":
        prompt = args.get("prompt")
        models = args.get("models") or []
        if not prompt or not models:
            return {
                "content": [{"type": "text", "text": "Both 'prompt' and non-empty 'models' list are required."}],
                "isError": True,
            }
        full_prompt = _attach_files_to_prompt(str(prompt), args.get("file_paths"))
        max_tokens = int(args["max_tokens"]) if args.get("max_tokens") else None
        sys_prompt = args.get("system_prompt")
        gear_arg = args.get("gear")
        snap_id = args.get("corpus_snapshot_id")
        dialect_arg = str(args.get("wire_dialect") or "openai_compat")
        limited_models = [str(m) for m in models[:5]]
        group_tag = f"多模型会诊 ({len(limited_models)} 模型)"

        # Anchor-Then-Burst fence if multiple DeepSeek requests share a frozen snapshot
        if snap_id and CORPUS_MGR.get_internal(snap_id):
            snap_rec = CORPUS_MGR.get_internal(snap_id)
            dec = route_reasoning_gear(
                TaskProfile(prefix_tokens=int(snap_rec["estimated_prefix_tokens"]) if snap_rec else 0),
                explicit_gear=gear_arg if (gear_arg and gear_arg.lower() != "auto") else None,
            )
            for ds_m in {m for m in limited_models if "deepseek" in m.lower()}:
                CORPUS_MGR.ensure_anchor_prewarmed(
                    snapshot_id=snap_id,
                    model=ds_m,
                    decision=dec,
                    wire_dialect=dialect_arg,
                    base_url=base_url,
                    http_json_fn=_http_json,
                    include_frozen_tools=False,
                )

        def _call_tracked(m_id: str) -> Dict[str, Any]:
            tid = TRACKER.start_task(
                kind="panel",
                title=str(prompt),
                requested_model=m_id,
                group_label=group_tag,
            )
            try:
                for fp in args.get("file_paths") or []:
                    TRACKER.add_step(
                        tid,
                        f"挂载上下文文件: {os.path.basename(fp)}",
                        detail=fp,
                        file_uri=_path_to_file_uri(fp),
                    )
                TRACKER.add_step(tid, f"并发请求模型 {m_id}", current_action=f"{m_id} 正在并行推理中...")
                r = _call_model(
                    base_url,
                    m_id,
                    full_prompt,
                    sys_prompt,
                    None,
                    max_tokens,
                    "auto",
                    gear=gear_arg,
                    wire_dialect=dialect_arg,
                    corpus_snapshot_id=snap_id,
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
        with concurrent.futures.ThreadPoolExecutor(max_workers=len(limited_models)) as pool:
            futs = [pool.submit(_call_tracked, m) for m in limited_models]
            for fut in futs:
                results.append(fut.result())

        any_ok = any(r.get("ok") for r in results)
        return {
            "content": [
                {
                    "type": "text",
                    "text": json.dumps({"base_url": base_url, "results": results}, ensure_ascii=False, indent=2),
                }
            ],
            "isError": not any_ok,
        }

    if name == "ccswitch_explore_codebase":
        prompt = args.get("prompt")
        workspace_dir = args.get("workspace_dir")
        if not prompt or not workspace_dir:
            return {
                "content": [{"type": "text", "text": "Both 'prompt' and 'workspace_dir' are required."}],
                "isError": True,
            }
        res = _run_explore_loop(
            base_url=base_url,
            workspace_dir=str(workspace_dir),
            prompt=str(prompt),
            explicit_model=args.get("model"),
            max_steps=int(args.get("max_steps") or 8),
            max_tokens=int(args["max_tokens"]) if args.get("max_tokens") else None,
            gear=args.get("gear"),
            corpus_snapshot_id=args.get("corpus_snapshot_id"),
            wire_dialect=str(args.get("wire_dialect") or "openai_compat"),
        )
        return {
            "content": [{"type": "text", "text": json.dumps(res, ensure_ascii=False, indent=2)}],
            "isError": not res.get("ok", False),
        }

    if name == "ccswitch_codex_exec":
        prompt = args.get("prompt")
        workspace_dir = args.get("workspace_dir")
        if not prompt or not workspace_dir:
            return {
                "content": [{"type": "text", "text": "Both 'prompt' and 'workspace_dir' are required."}],
                "isError": True,
            }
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
            return {
                "content": [{"type": "text", "text": json.dumps({"ok": True, "cleared_count": removed}, indent=2)}],
                "isError": False,
            }
        if action == "delete":
            sid = str(args.get("corpus_snapshot_id") or "")
            if not sid:
                return {"content": [{"type": "text", "text": "corpus_snapshot_id is required for delete"}], "isError": True}
            deleted = CORPUS_MGR.delete_snapshot(sid)
            return {
                "content": [{"type": "text", "text": json.dumps({"ok": deleted, "corpus_snapshot_id": sid}, indent=2)}],
                "isError": not deleted,
            }
        if action == "prewarm":
            sid = str(args.get("corpus_snapshot_id") or "")
            rec = CORPUS_MGR.get_internal(sid)
            if not rec:
                return {"content": [{"type": "text", "text": f"Unknown corpus_snapshot_id: {sid}"}], "isError": True}
            model_id = str(args.get("model") or "deepseek-flash")
            gear_code = str(args.get("gear") or "G2")
            dialect = str(args.get("wire_dialect") or "openai_compat")
            dec = route_reasoning_gear(
                TaskProfile(prefix_tokens=int(rec["estimated_prefix_tokens"])),
                explicit_gear=gear_code,
            )
            anchor = CORPUS_MGR.ensure_anchor_prewarmed(
                snapshot_id=sid,
                model=model_id,
                decision=dec,
                wire_dialect=dialect,
                base_url=base_url,
                http_json_fn=_http_json,
                include_frozen_tools=True,
                force=True,
            )
            return {
                "content": [{"type": "text", "text": json.dumps(anchor, ensure_ascii=False, indent=2)}],
                "isError": not anchor.get("ok", False),
            }

        # Default action == "build"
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
            model_id = str(args.get("model") or "deepseek-flash")
            gear_code = str(args.get("gear") or "G2")
            dialect = str(args.get("wire_dialect") or "openai_compat")
            dec = route_reasoning_gear(
                TaskProfile(prefix_tokens=int(snap_pub["estimated_prefix_tokens"])),
                explicit_gear=gear_code,
            )
            snap_pub["anchor_prewarm"] = CORPUS_MGR.ensure_anchor_prewarmed(
                snapshot_id=sid,
                model=model_id,
                decision=dec,
                wire_dialect=dialect,
                base_url=base_url,
                http_json_fn=_http_json,
                include_frozen_tools=True,
            )
        return {
            "content": [{"type": "text", "text": json.dumps(snap_pub, ensure_ascii=False, indent=2)}],
            "isError": False,
        }

    if name == "ccswitch_dispatch_subagent":
        workspace_dir = str(args.get("workspace_dir") or "")
        if not workspace_dir:
            return {"content": [{"type": "text", "text": "'workspace_dir' is required."}], "isError": True}

        tickets_arg = args.get("tickets")
        objective_arg = args.get("objective")
        if not tickets_arg and not objective_arg:
            return {
                "content": [{"type": "text", "text": "Provide either 'objective' (single ticket) or 'tickets' (parallel burst array)."}],
                "isError": True,
            }

        snap_id = args.get("corpus_snapshot_id")
        model_id = args.get("model") or "deepseek-flash"
        dialect = str(args.get("wire_dialect") or "openai_compat")
        shared_gear = args.get("gear")

        # Auto-build stratified Layer-2 snapshot when requested (or for multi-ticket bursts)
        auto_build = bool(args.get("auto_build_snapshot", False))
        if not snap_id and auto_build:
            built = CORPUS_MGR.build_snapshot(
                workspace_dir=workspace_dir,
                snapshot_label="auto_pool",
                dirty_files=args.get("dirty_files"),
            )
            snap_id = built["corpus_snapshot_id"]

        # Single-ticket execution
        if not tickets_arg:
            env = run_master_worker_ticket(
                base_url=base_url,
                workspace_dir=workspace_dir,
                objective=str(objective_arg),
                http_json_fn=_http_json,
                pick_online_model_fn=_pick_first_online_model,
                base_exec_explorer_fn=_exec_explorer_tool,
                corpus_mgr=CORPUS_MGR,
                tracker=TRACKER,
                explicit_model=args.get("model"),
                default_model="deepseek-flash",
                corpus_snapshot_id=snap_id,
                explicit_gear=shared_gear if (shared_gear and shared_gear.lower() != "auto") else None,
                complexity=args.get("complexity") or "standard",
                requires_reasoning=bool(args.get("requires_reasoning", True)),
                wire_dialect=dialect,
                tool_allowlist=args.get("tool_allowlist"),
                entry_hints=args.get("entry_hints"),
                acceptance_criteria=args.get("acceptance_criteria"),
                dirty_files=args.get("dirty_files"),
                verification_phase_prompt=args.get("verification_phase_prompt"),
                max_react_steps=int(args.get("max_react_steps") or 12),
                max_output_tokens=int(args["max_output_tokens"]) if args.get("max_output_tokens") else None,
                schedule_policy=str(args.get("schedule_policy") or "REALTIME"),
                auto_escalate_on_stall=bool(args.get("auto_escalate_on_stall", True)),
            )
            return {
                "content": [{"type": "text", "text": json.dumps(env, ensure_ascii=False, indent=2)}],
                "isError": not env.get("ok", True) if env.get("status") != "DEFERRED_PEAK" else False,
            }

        # Multi-ticket Two-Phase `Anchor-Then-Burst` parallel execution!
        ticket_list = list(tickets_arg)[:8]
        anchor_report = None
        if snap_id and CORPUS_MGR.get_internal(snap_id):
            rec = CORPUS_MGR.get_internal(snap_id)
            anchor_dec = route_reasoning_gear(
                TaskProfile(
                    prefix_tokens=int(rec["estimated_prefix_tokens"]) if rec else 0,
                    complexity=args.get("complexity") or "standard",
                    requires_reasoning=bool(args.get("requires_reasoning", True)),
                    expected_react_steps=6,
                ),
                explicit_gear=shared_gear if (shared_gear and shared_gear.lower() != "auto") else None,
            )
            anchor_report = CORPUS_MGR.ensure_anchor_prewarmed(
                snapshot_id=snap_id,
                model=str(model_id),
                decision=anchor_dec,
                wire_dialect=dialect,
                base_url=base_url,
                http_json_fn=_http_json,
                include_frozen_tools=True,
            )

        batch_label = f"并发子代理集群 ({len(ticket_list)} 工单)"

        def _run_one(idx: int, item: Dict[str, Any]) -> Dict[str, Any]:
            t_gear = item.get("gear") or shared_gear
            return run_master_worker_ticket(
                base_url=base_url,
                workspace_dir=workspace_dir,
                objective=str(item.get("objective") or f"Ticket #{idx + 1}"),
                http_json_fn=_http_json,
                pick_online_model_fn=_pick_first_online_model,
                base_exec_explorer_fn=_exec_explorer_tool,
                corpus_mgr=CORPUS_MGR,
                tracker=TRACKER,
                explicit_model=args.get("model"),
                default_model="deepseek-flash",
                corpus_snapshot_id=snap_id,
                explicit_gear=t_gear if (t_gear and str(t_gear).lower() != "auto") else None,
                complexity=item.get("complexity") or args.get("complexity") or "standard",
                requires_reasoning=bool(item.get("requires_reasoning", args.get("requires_reasoning", True))),
                wire_dialect=dialect,
                tool_allowlist=item.get("tool_allowlist") or args.get("tool_allowlist"),
                entry_hints=item.get("entry_hints") or args.get("entry_hints"),
                acceptance_criteria=item.get("acceptance_criteria") or args.get("acceptance_criteria"),
                dirty_files=args.get("dirty_files"),
                max_react_steps=int(item.get("max_react_steps") or args.get("max_react_steps") or 12),
                max_output_tokens=int(args["max_output_tokens"]) if args.get("max_output_tokens") else None,
                schedule_policy=str(args.get("schedule_policy") or "REALTIME"),
                auto_prewarm=False,  # Already anchored at batch barrier!
                auto_escalate_on_stall=bool(args.get("auto_escalate_on_stall", True)),
                group_label=batch_label,
            )

        envelopes: List[Dict[str, Any]] = []
        with concurrent.futures.ThreadPoolExecutor(max_workers=min(6, len(ticket_list))) as pool:
            futs = [pool.submit(_run_one, i, tk) for i, tk in enumerate(ticket_list)]
            for fut in futs:
                envelopes.append(fut.result())

        tot_hit = sum(int((e.get("telemetry") or {}).get("prompt_cache_hit_tokens") or 0) for e in envelopes)
        tot_miss = sum(int((e.get("telemetry") or {}).get("prompt_cache_miss_tokens") or 0) for e in envelopes)
        denom = tot_hit + tot_miss
        batch_out = {
            "protocol_version": "1.3",
            "ok": any(e.get("ok") for e in envelopes),
            "corpus_snapshot_id": snap_id,
            "frozen_tools_hash": FROZEN_TOOLS_HASH,
            "anchor_prewarm": anchor_report,
            "batch_telemetry": {
                "ticket_count": len(envelopes),
                "prompt_cache_hit_tokens": tot_hit,
                "prompt_cache_miss_tokens": tot_miss,
                "batch_cache_hit_ratio": round(tot_hit / denom, 4) if denom > 0 else 0.0,
                "relay_pool_jitter_warning": any(
                    bool((e.get("telemetry") or {}).get("relay_pool_jitter_warning")) for e in envelopes
                ),
            },
            "results": envelopes,
        }
        return {
            "content": [{"type": "text", "text": json.dumps(batch_out, ensure_ascii=False, indent=2)}],
            "isError": not batch_out["ok"],
        }

    return {"content": [{"type": "text", "text": f"Unknown tool: {name}"}], "isError": True}


def _read_message(stdin_buf) -> Tuple[Optional[Dict[str, Any]], str]:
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
                            "serverInfo": {"name": "ccswitch", "version": "1.4.0"},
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
                    html_text = _load_monitor_html()
                    send_reply(
                        {
                            "jsonrpc": "2.0",
                            "id": req_id,
                            "result": {
                                "contents": [
                                    {
                                        "uri": MONITOR_UI_URI,
                                        "mimeType": "text/html;profile=mcp-app",
                                        "text": html_text,
                                    }
                                ]
                            },
                        },
                        framing,
                    )
                elif uri == CARD_UI_URI:
                    html_text = _load_card_html()
                    send_reply(
                        {
                            "jsonrpc": "2.0",
                            "id": req_id,
                            "result": {
                                "contents": [
                                    {
                                        "uri": CARD_UI_URI,
                                        "mimeType": "text/html;profile=mcp-app",
                                        "text": html_text,
                                    }
                                ]
                            },
                        },
                        framing,
                    )
                else:
                    send_reply(
                        {
                            "jsonrpc": "2.0",
                            "id": req_id,
                            "error": {"code": -32602, "message": f"Unknown resource URI: {uri}"},
                        },
                        framing,
                    )
            elif method == "prompts/list":
                send_reply({"jsonrpc": "2.0", "id": req_id, "result": {"prompts": []}}, framing)
            elif method == "tools/call":
                tool_name = str(params.get("name") or "")
                tool_args = params.get("arguments") or {}
                try:
                    call_result = _handle_tool_call(tool_name, tool_args)
                except Exception as exc:
                    call_result = {
                        "content": [{"type": "text", "text": f"CC Switch MCP tool error: {exc}"}],
                        "isError": True,
                    }
                send_reply({"jsonrpc": "2.0", "id": req_id, "result": call_result}, framing)
            else:
                send_reply(
                    {
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "error": {"code": -32601, "message": f"Method not found: {method}"},
                    },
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
