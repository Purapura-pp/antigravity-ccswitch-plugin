#!/usr/bin/env python3
"""
Antigravity `PreInvocation` Lifecycle Hook for `#ccswitch` Zero-Token Instant Ledger & Preflight (v1.5.0).

Dual-mode behavior (gated strictly on `invocationNum == 0` so multi-step tool loops add zero overhead):
1. Pure local query (`#ccswitch`, `#ccswitch status`, `#ccswitch kv`, `#ccswitch help`):
   Reads atomic `ccswitch_runtime_state.json` (`~/.gemini/ccswitch_runtime_state.json` / `${PLUGIN_DATA}` /
   temp mirror), probes local CC Switch (`127.0.0.1:15721`) TCP liveness, and renders the 5 Whitelist
   Channels' breaker countdowns, semantic TTFT, KV hit ratios, Host Takeover stats (Rank 20 / Rank 60),
   and cumulative `Saved USD` via `systemMessage.metadata.user_markdown` (`terminationBehavior: "terminate"`)
   -> 0 LLM calls, 0 tokens consumed.
2. Task prefix (`#ccswitch <task instructions>`):
   Injects a compact preflight `systemMessage` with live 5-whitelist breaker availability and UTC off-peak
   status (`terminationBehavior: ""`) so the main agent dispatches immediately.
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

DEFAULT_WHITELIST_ROWS = [
    {"rank": 10, "canonical_id": "deepseek-v4-flash", "effort_badge": "G2 · HIGH"},
    {"rank": 30, "canonical_id": "gpt-6.2-sol", "effort_badge": "HIGH"},
    {"rank": 40, "canonical_id": "gpt-6-astra", "effort_badge": "ULTRA"},
    {"rank": 50, "canonical_id": "gpt-6.2-astra", "effort_badge": "ULTRA"},
    {"rank": 55, "canonical_id": "gpt-6.3-astra", "effort_badge": "ULTRA"},
]

PURE_STATUS_ARGS = {
    "",
    "status",
    "kv",
    "cache",
    "channels",
    "models",
    "breakers",
    "logs",
    "log",
    "help",
    "?",
    "状态",
    "缓存",
    "渠道",
    "监控",
    "熔断",
    "日志",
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


def _candidate_runtime_files() -> List[str]:
    candidates: List[str] = []
    explicit = os.environ.get("CCSWITCH_RUNTIME_STATE_FILE", "").strip()
    if explicit and "${" not in explicit:
        candidates.append(explicit)
    pdata = os.environ.get("PLUGIN_DATA", "").strip()
    if pdata and "${" not in pdata:
        candidates.append(os.path.join(pdata, "ccswitch_runtime_state.json"))
    candidates.append(os.path.join(os.path.expanduser("~"), ".gemini", "ccswitch_runtime_state.json"))
    candidates.append(os.path.join(tempfile.gettempdir(), "antigravity_ccswitch_runtime_state.json"))
    return candidates


def _load_latest_json(paths: List[str]) -> Dict[str, Any]:
    existing = [p for p in paths if os.path.isfile(p)]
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

    ledger = _load_latest_json(_candidate_runtime_files())
    channels = ledger.get("whitelist_channels")
    if not isinstance(channels, list) or not channels:
        channels = [
            {
                **row,
                "ui_state_badge": "HEALTHY",
                "ttft_ms": None,
                "kv_hit_ratio": None,
                "weighted_error_rate": 0.0,
                "passive_escalation_rate": 0.0,
                "saved_usd": 0.0,
                "diagnostic_badges": [],
            }
            for row in DEFAULT_WHITELIST_ROWS
        ]

    kvs = ledger.get("kv_cache_summary") if isinstance(ledger.get("kv_cache_summary"), dict) else {}
    host_card = ledger.get("host_takeover_card") if isinstance(ledger.get("host_takeover_card"), dict) else {}
    counts = ledger.get("counts") if isinstance(ledger.get("counts"), dict) else {}

    return {
        "host_port": f"{host}:{port}",
        "reachable": reachable,
        "audit_log_path": str(ledger.get("audit_log_path") or ""),
        "billing": billing,
        "channels": channels,
        "kvs": kvs,
        "host_card": host_card,
        "counts": counts,
    }


def _build_instant_markdown(snap: Dict[str, Any]) -> str:
    route_str = f"🟢 在线 (`{snap['host_port']}`)" if snap["reachable"] else f"🔴 未连接 (`{snap['host_port']}`)"
    bw = snap["billing"]
    if bw.get("is_offpeak"):
        bill_str = "🟢 **闲时 5 折窗口** (`OFFPEAK_50PCT`)"
    else:
        mins = bw.get("minutes_until_offpeak") or 0
        bill_str = f"🟡 高峰原价窗口（约 `{mins}` 分钟后转入五折闲时）"

    kvs = snap["kvs"]
    hit_toks = int(kvs.get("prompt_cache_hit_tokens") or 0)
    miss_toks = int(kvs.get("prompt_cache_miss_tokens") or 0)
    overall_ratio = kvs.get("overall_cache_hit_ratio")
    saved_usd = float(kvs.get("saved_usd") or 0.0)
    cost_usd = float(kvs.get("estimated_cost_usd") or 0.0)

    kv_str = (
        f"**{float(overall_ratio) * 100:.1f}%**（命中 `{_fmt_tok(hit_toks)}` / 未命中 `{_fmt_tok(miss_toks)}`）"
        if overall_ratio is not None
        else "待采样"
    )
    hc = snap["host_card"]
    r20 = int(hc.get("rank20_fast_subagent") or 0)
    r60_sub = int(hc.get("rank60_high_subagent") or 0)
    r60_self = int(hc.get("rank60_master_self") or 0)
    cnt = snap["counts"]

    lines = [
        "### ⚡ CC Switch v1.5.0 五大白名单实时状态账本（0 Token 秒回）",
        "",
        "| 全局指标 | 实时状态 |",
        "| :--- | :--- |",
        f"| **本地网关 / 计费窗口** | {route_str} · {bill_str} |",
        f"| **累计 KV 命中率 / 省钱账单** | {kv_str} · **净省 \\${saved_usd:.4f}**（实际等效 \\${cost_usd:.4f}） |",
        f"| **反重力宿主接管 (Rank 20 / 60)** | `Rank 20 (Hydrogen)`: `{r20}` 次 · `Rank 60 (Pro 子代理)`: `{r60_sub}` 次 · `Master Self`: `{r60_self}` 次 |",
        f"| **工单队列计数** | 运行中 `{cnt.get('running', 0)}` · 已完成 `{cnt.get('done', 0)}` · 异常 `{cnt.get('error', 0)}` |",
        "",
        "#### 五大白名单外部通道（其余非白名单通道已物理屏蔽）",
        "",
        "| Rank | 白名单通道 | 熔断状态 | 思考档位 | 语义 TTFT | KV Hit % | Err % / Esc % | 诊断胶囊 |",
        "| :---: | :--- | :--- | :---: | :---: | :---: | :---: | :--- |",
    ]

    for ch in snap["channels"]:
        rk = ch.get("rank", "-")
        cid = ch.get("canonical_id", "")
        st_badge = ch.get("ui_state_badge") or "HEALTHY"
        icon = "🟢" if st_badge == "HEALTHY" else ("🟡" if st_badge == "PROBING" else "🔴")
        eff = ch.get("effort_badge") or "-"
        ttft = f"`{ch['ttft_ms']}ms`" if ch.get("ttft_ms") is not None else "`-`"
        kvr = f"`{float(ch['kv_hit_ratio']) * 100:.1f}%`" if ch.get("kv_hit_ratio") is not None else "`-`"
        err_p = float(ch.get("weighted_error_rate") or 0.0) * 100.0
        esc_p = float(ch.get("passive_escalation_rate") or 0.0) * 100.0
        diag_items = [f"`{b}`" for b in (ch.get("diagnostic_badges") or [])]
        trip_r = str(ch.get("trip_reason") or "").strip()
        last_f = str(ch.get("last_fault_code") or "").strip()
        if trip_r and st_badge != "HEALTHY":
            diag_items.insert(0, f"⚡`{trip_r}`")
        elif last_f and err_p > 0:
            diag_items.append(f"最近:`{last_f}`")
        badges = ", ".join(diag_items) or "-"
        lines.append(
            f"| **{rk}** | `{cid}` | {icon} `{st_badge}` | `{eff}` | {ttft} | {kvr} | `{err_p:.0f}%` / `{esc_p:.0f}%` | {badges} |"
        )

    if snap.get("audit_log_path"):
        lines.extend(["", f"* **持久化审计日志 (JSONL)**：`{snap['audit_log_path']}`"])

    lines.extend([
        "",
        "**快捷指令**：`#ccswitch card` 渲染内联交互卡片；`#ccswitch <任务描述>` 带实时熔断健康态直派工单。",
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
            "injectSteps": [{"systemMessage": {"systemMessage": card_directive}}],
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
                        "metadata": {"user_markdown": _build_instant_markdown(snap)},
                    }
                }
            ],
            "terminationBehavior": "terminate",
        }
        sys.stdout.write(json.dumps(out, ensure_ascii=False) + "\n")
        return

    healthy_wl = [
        f"{c['canonical_id']}(R{c['rank']})"
        for c in snap["channels"]
        if str(c.get("ui_state_badge") or "HEALTHY") != "OPEN"
        and not str(c.get("ui_state_badge") or "").startswith("OPEN")
    ]
    preflight = (
        f"[CC Switch v1.5.0 Preflight] Router {snap['host_port']}: "
        f"{'ONLINE' if snap['reachable'] else 'OFFLINE'} | "
        f"Billing: {snap['billing'].get('window')} | "
        f"Healthy 5-Whitelist channels: {', '.join(healthy_wl) or 'NONE (escalate to Rank 60)'}. "
        "Load `ccswitch-router` SKILL.md first and dispatch strictly through `ccswitch_dispatch`."
    )
    out = {
        "injectSteps": [{"systemMessage": {"systemMessage": preflight}}],
        "terminationBehavior": "",
    }
    sys.stdout.write(json.dumps(out, ensure_ascii=False) + "\n")


if __name__ == "__main__":
    try:
        main()
    except Exception:
        sys.stdout.write("{}\n")
