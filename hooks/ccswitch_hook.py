#!/usr/bin/env python3
"""
Antigravity `PreInvocation` Lifecycle Hook for `#ccswitch` Local Instant Status & Preflight.

Dual-mode behavior (gated strictly on `invocationNum == 0` so multi-step tool loops add zero overhead):
1. Pure local query (`#ccswitch`, `#ccswitch status`, `#ccswitch kv`, `#ccswitch help`):
   Probes local CC Switch (`127.0.0.1:15721`), DeepSeek UTC 50% off-peak clock, `~/.codex/config.toml`,
   and persistent KV cache telemetry in <200ms, renders an inline Markdown dashboard directly via
   `systemMessage.metadata.user_markdown` (`systemMessage: ""`), and sets
   `"terminationBehavior": "terminate"` -> 0 LLM calls, 0 tokens consumed.
2. Task prefix (`#ccswitch <task instructions>`):
   Injects a compact preflight `systemMessage` with live router liveness, billing window, and
   cached online channels (`"terminationBehavior": ""`) so the main agent dispatches immediately.
"""

import json
import os
import re
import socket
import sys
import tempfile
import urllib.parse
from typing import Any, Dict, List, Optional

HOOK_DIR = os.path.dirname(os.path.abspath(__file__))
PLUGIN_ROOT = os.path.dirname(HOOK_DIR)
SERVER_DIR = os.path.join(PLUGIN_ROOT, "server")
if SERVER_DIR not in sys.path:
    sys.path.insert(0, SERVER_DIR)

try:
    from deepseek_scheduler import inspect_billing_window  # type: ignore
except Exception:
    inspect_billing_window = None  # type: ignore

PURE_STATUS_ARGS = {
    "",
    "status",
    "kv",
    "cache",
    "channels",
    "models",
    "help",
    "?",
    "状态",
    "缓存",
    "渠道",
    "监控",
}


def _configure_utf8_stdio() -> None:
    for stream in (sys.stdin, sys.stdout):
        reconf = getattr(stream, "reconfigure", None)
        if callable(reconf):
            try:
                reconf(encoding="utf-8")
            except Exception:
                pass


def _extract_clean_user_input(raw: str) -> str:
    txt = (raw or "").strip()
    m = re.search(r"<USER_REQUEST>(.*?)</USER_REQUEST>", txt, flags=re.DOTALL)
    if m:
        txt = m.group(1).strip()
    return txt


def _read_codex_model() -> str:
    cfg = os.path.expanduser("~/.codex/config.toml")
    if not os.path.isfile(cfg):
        return "未配置"
    try:
        with open(cfg, "r", encoding="utf-8", errors="replace") as f:
            for line in f:
                s = line.strip()
                if s.startswith("["):
                    break
                m = re.match(r'^model\s*=\s*["\']([^"\']+)["\']', s)
                if m:
                    return m.group(1)
    except OSError:
        pass
    return "未指定"


def _candidate_state_files() -> List[str]:
    candidates: List[str] = []
    explicit = os.environ.get("CCSWITCH_STATE_FILE", "").strip()
    if explicit and "${" not in explicit:
        candidates.append(explicit)
    pdata = os.environ.get("PLUGIN_DATA", "").strip()
    if pdata and "${" not in pdata:
        candidates.append(os.path.join(pdata, "ccswitch_live_state.json"))
    candidates.append(os.path.join(tempfile.gettempdir(), "antigravity_ccswitch_live_state.json"))
    return candidates


def _load_latest_state() -> Dict[str, Any]:
    existing = [p for p in _candidate_state_files() if os.path.isfile(p)]
    if not existing:
        return {}
    existing.sort(key=lambda p: os.path.getmtime(p), reverse=True)
    for path in existing:
        try:
            with open(path, "r", encoding="utf-8", errors="replace") as f:
                data = json.load(f)
            if isinstance(data, dict):
                return data
        except Exception:
            continue
    return {}


def _fmt_tok(n: int) -> str:
    if n >= 1_000_000:
        return f"{n / 1_000_000:.2f}M"
    if n >= 1_000:
        return f"{n / 1_000:.1f}k"
    return str(n)


def _collect_local_snapshot() -> Dict[str, Any]:
    base_url = os.environ.get("CCSWITCH_BASE_URL", "http://127.0.0.1:15721/v1").rstrip("/")
    parsed = urllib.parse.urlparse(base_url)
    host = parsed.hostname or "127.0.0.1"
    port = parsed.port or 15721

    reachable = False
    try:
        with socket.create_connection((host, port), timeout=0.18):
            reachable = True
    except OSError:
        reachable = False

    billing = (
        inspect_billing_window()
        if callable(inspect_billing_window)
        else {"window": "UNKNOWN", "is_offpeak": True, "minutes_until_offpeak": 0}
    )

    state = _load_latest_state()
    tasks_map = state.get("tasks") if isinstance(state.get("tasks"), dict) else {}
    tasks = list(tasks_map.values())

    running_cnt = sum(1 for t in tasks if isinstance(t, dict) and t.get("status") == "running")
    done_cnt = sum(1 for t in tasks if isinstance(t, dict) and t.get("status") == "done")
    err_cnt = sum(1 for t in tasks if isinstance(t, dict) and t.get("status") in ("error", "interrupted"))

    hit_toks = 0
    miss_toks = 0
    cot_toks = 0
    out_toks = 0
    cost_usd = 0.0
    jitter_warn = False

    for t in tasks:
        if not isinstance(t, dict):
            continue
        kvt = t.get("kv_telemetry")
        if isinstance(kvt, dict):
            if kvt.get("cache_reported"):
                hit_toks += int(kvt.get("prompt_cache_hit_tokens") or 0)
                miss_toks += int(kvt.get("prompt_cache_miss_tokens") or 0)
            cot_toks += int(kvt.get("reasoning_tokens") or 0)
            out_toks += int(kvt.get("total_output_tokens") or 0)
            cost_usd += float(kvt.get("estimated_cost_usd") or 0.0)
            if kvt.get("relay_pool_jitter_warning"):
                jitter_warn = True

    denom = hit_toks + miss_toks
    hit_ratio: Optional[float] = (hit_toks / denom) if denom > 0 else None

    probe = state.get("channel_probe") if isinstance(state.get("channel_probe"), dict) else {}
    online_models = probe.get("online_models") if isinstance(probe.get("online_models"), list) else []

    return {
        "host_port": f"{host}:{port}",
        "reachable": reachable,
        "codex_model": _read_codex_model(),
        "billing": billing,
        "running_cnt": running_cnt,
        "done_cnt": done_cnt,
        "err_cnt": err_cnt,
        "hit_toks": hit_toks,
        "miss_toks": miss_toks,
        "hit_ratio": hit_ratio,
        "cot_toks": cot_toks,
        "out_toks": out_toks,
        "cost_usd": cost_usd,
        "jitter_warn": jitter_warn,
        "online_models": online_models,
    }


def _build_instant_markdown(snap: Dict[str, Any]) -> str:
    route_str = f"🟢 在线 (`{snap['host_port']}`)" if snap["reachable"] else f"🔴 未连接 (`{snap['host_port']}`)"
    bw = snap["billing"]
    if bw.get("is_offpeak"):
        bill_str = "🟢 **闲时 5 折窗口** (`OFFPEAK_50PCT`)"
    else:
        mins = bw.get("minutes_until_offpeak") or 0
        bill_str = f"🟡 高峰原价窗口（约 `{mins}` 分钟后转入五折闲时）"

    if snap["hit_ratio"] is not None:
        pct = snap["hit_ratio"] * 100.0
        kv_str = (
            f"**{pct:.1f}%**（命中 `{_fmt_tok(snap['hit_toks'])}` / "
            f"未命中 `{_fmt_tok(snap['miss_toks'])}`）"
        )
    else:
        kv_str = "待采样（尚未运行带 KV 遥测的任务）"

    online = snap["online_models"]
    online_str = (
        ", ".join(f"`{m}`" for m in online[:8]) + (f" 等 {len(online)} 个" if len(online) > 8 else "")
        if online
        else "暂无缓存测活记录（可在侧栏监控台点击「测活渠道」）"
    )

    lines = [
        "### ⚡ CC Switch 本地只读状态快查（0 Token 秒回）",
        "",
        "| 监控指标 | 当前实时状态 |",
        "| :--- | :--- |",
        f"| **本地路由端口** | {route_str} |",
        f"| **DeepSeek 计费时段** | {bill_str} |",
        f"| **累计 KV 缓存命中率** | {kv_str} |",
        f"| **任务队列统计** | 运行中 `{snap['running_cnt']}` · 已完成 `{snap['done_cnt']}` · 异常 `{snap['err_cnt']}` |",
        f"| **思考链 / 总输出** | `{_fmt_tok(snap['cot_toks'])}` / `{_fmt_tok(snap['out_toks'])}`（官方等效 \\${snap['cost_usd']:.4f}） |",
        f"| **Codex 默认配置模型** | `{snap['codex_model']}` |",
        f"| **最近测活在线通道** | {online_str} |",
    ]
    if snap["jitter_warn"]:
        lines.extend([
            "",
            "> **⚠ 缓存抖动提示**：检测到相同冻结前缀池下 KV 命中率曾跌破 50%，可能由上游多 Key 号池轮询跨账号隔离引起。",
        ])
    lines.extend([
        "",
        "**快捷用法**：直接输入 `#ccswitch <你的派单任务>` 可带实时通道状态直派任务；输入 `打开 CC Switch 监控台` 可唤起右侧栏实时面板。",
    ])
    return "\n".join(lines)


def main() -> None:
    _configure_utf8_stdio()
    raw_stdin = sys.stdin.read()
    if not raw_stdin.strip():
        sys.stdout.write("{}\n")
        return

    payload = json.loads(raw_stdin)
    if not isinstance(payload, dict):
        sys.stdout.write("{}\n")
        return

    # Only run once at turn start (invocationNum == 0)
    if int(payload.get("invocationNum", 0) or 0) != 0:
        sys.stdout.write("{}\n")
        return

    user_input = _extract_clean_user_input(str(payload.get("lastUserInput") or ""))
    m = re.match(r"^#ccswitch(?:\s+(.*))?$", user_input, flags=re.IGNORECASE | re.DOTALL)
    if not m:
        sys.stdout.write("{}\n")
        return

    sub_arg = (m.group(1) or "").strip()
    snap = _collect_local_snapshot()

    if sub_arg.lower() in {"card", "ui", "卡片", "面板"}:
        card_directive = (
            "[#ccswitch Interactive Card Hook] Immediately call `ccswitch_status_card` "
            "(via call_mcp_tool on server `ccswitch_ccswitch`) with `{}` and reply in one concise line."
        )
        out = {
            "injectSteps": [
                {
                    "systemMessage": {
                        "systemMessage": card_directive,
                    }
                }
            ],
            "terminationBehavior": "",
        }
        sys.stdout.write(json.dumps(out, ensure_ascii=False) + "\n")
        return

    if sub_arg.lower() in PURE_STATUS_ARGS:
        out = {
            "injectSteps": [
                {
                    "systemMessage": {
                        "systemMessage": "",
                        "metadata": {
                            "user_markdown": _build_instant_markdown(snap),
                        },
                    }
                }
            ],
            "terminationBehavior": "terminate",
        }
        sys.stdout.write(json.dumps(out, ensure_ascii=False) + "\n")
        return

    # Mode 2: `#ccswitch <task>` -> inject preflight telemetry for main model without terminating
    online_hint = ", ".join(snap["online_models"][:6]) if snap["online_models"] else "unprobed (deepseek-flash preferred)"
    preflight = (
        f"[CC Switch Hook Preflight] Local router {snap['host_port']}: "
        f"{'ONLINE' if snap['reachable'] else 'OFFLINE'} | "
        f"DeepSeek window: {snap['billing'].get('window')} | "
        f"Codex configured model: {snap['codex_model']} | "
        f"Cached online channels: {online_hint}. "
        "Dispatch external model work via ccswitch MCP tools (load ccswitch-router SKILL.md first)."
    )
    out = {
        "injectSteps": [
            {
                "systemMessage": {
                    "systemMessage": preflight,
                }
            }
        ],
        "terminationBehavior": "",
    }
    sys.stdout.write(json.dumps(out, ensure_ascii=False) + "\n")


if __name__ == "__main__":
    try:
        main()
    except Exception:
        sys.stdout.write("{}\n")
