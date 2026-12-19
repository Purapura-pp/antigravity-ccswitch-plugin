#!/usr/bin/env python3
"""
Two-Stage Semantic SSE Client, 5-Model Whitelist Parameter Enforcer, and 3-Bucket
Fault Classifier for `antigravity-ccswitch-plugin` (v1.5.0).

Implements:
1. 5-Model External Whitelist (`deepseek-v4-flash` [alias `deepseek-flash`], `gpt-6.2-sol`,
   `gpt-6-astra`, `gpt-6.2-astra`, `gpt-6.3-astra`) with strict parameter sanitization:
   - Strips `temperature` / `top_p` / `thinking` / `"none"` / `"persistent"` on GPT-6.x;
   - Locks Astra business tickets to `"ultra"` with automatic `"ultra" -> "max"` HTTP 400
     dialect self-healing (`relay_rejects_ultra=True`, zero error penalty);
   - Locks panel/channel probes (`ping`) to `G0` (`thinking: disabled` on DeepSeek, `"low"` on GPT-6).
2. Two-Stage Monotonic Semantic SSE Watchdog (`http.client`, `time.monotonic()`):
   - Phase 1 (`TTFT`): ignores HTTP 200 headers, blank lines, `: keep-alive` comments, and
     empty `delta` frames (`{"role": "assistant"}`); enforces strict deadline until the first
     non-empty `content`, `reasoning_content`, or `tool_calls` token arrives.
   - Phase 2 (`Chunk Idle`): resets idle timer on every semantic delta so long 90s+ CoT streams
     never false-timeout, while stalled streams or missing `data: [DONE]` fail deterministically.
3. Three-Bucket Response Fault Classifier:
   - `CHANNEL_FAULT` (`1.0` hard fault / `0.6` HTTP 429 / Pseudo-200 empty, corrupt tool JSON,
     or `<160`-char gateway error string);
   - `PAYLOAD_FATAL` (`0.0` weight for `context_length_exceeded` or corrupt image/file);
   - `NONE` (valid response).
"""

from dataclasses import dataclass, field
import http.client
import json
import os
import socket
import ssl
import threading
import time
import urllib.parse
import random
import re
from typing import Any, Callable, Dict, List, Literal, Optional, Tuple

# ---------------------------------------------------------------------------
# 5-Model External Whitelist & Rank Matrix (Rank 10 - Rank 60)
# ---------------------------------------------------------------------------

RANK_DEEPSEEK_FLASH = 10
RANK_HOST_FAST = 20       # Antigravity built-in Gemini 4 Hydrogen / Neon
RANK_GPT_62_SOL = 30
RANK_GPT_6_ASTRA = 40
RANK_GPT_62_ASTRA = 50
RANK_GPT_63_ASTRA = 55
RANK_HOST_TOP = 60        # Antigravity built-in Argon / Carbon / Master Self


@dataclass(frozen=True)
class WhitelistModelSpec:
    canonical_id: str
    aliases: Tuple[str, ...]
    rank: int
    family: Literal["deepseek", "gpt_sol", "gpt_astra"]
    ttft_timeout_s: float
    prewarm_ttft_timeout_s: float
    chunk_idle_timeout_s: float
    window_seconds: float
    max_samples: int
    min_samples: int
    error_rate_threshold: float
    consecutive_hard_limit: int
    cooldown_base_s: float
    cooldown_max_s: float


WHITELIST_SPECS: Tuple[WhitelistModelSpec, ...] = (
    WhitelistModelSpec(
        canonical_id="deepseek-v4-flash",
        aliases=("deepseek-v4-flash", "deepseek-flash"),
        rank=RANK_DEEPSEEK_FLASH,
        family="deepseek",
        ttft_timeout_s=15.0,
        prewarm_ttft_timeout_s=45.0,
        chunk_idle_timeout_s=30.0,
        window_seconds=180.0,
        max_samples=20,
        min_samples=5,
        error_rate_threshold=0.25,
        consecutive_hard_limit=3,
        cooldown_base_s=60.0,
        cooldown_max_s=600.0,
    ),
    WhitelistModelSpec(
        canonical_id="gpt-6.2-sol",
        aliases=("gpt-6.2-sol",),
        rank=RANK_GPT_62_SOL,
        family="gpt_sol",
        ttft_timeout_s=45.0,
        prewarm_ttft_timeout_s=45.0,
        chunk_idle_timeout_s=30.0,
        window_seconds=600.0,
        max_samples=8,
        min_samples=3,
        error_rate_threshold=0.34,
        consecutive_hard_limit=2,
        cooldown_base_s=120.0,
        cooldown_max_s=600.0,
    ),
    WhitelistModelSpec(
        canonical_id="gpt-6-astra",
        aliases=("gpt-6-astra",),
        rank=RANK_GPT_6_ASTRA,
        family="gpt_astra",
        ttft_timeout_s=75.0,
        prewarm_ttft_timeout_s=75.0,
        chunk_idle_timeout_s=45.0,
        window_seconds=600.0,
        max_samples=6,
        min_samples=3,
        error_rate_threshold=0.34,
        consecutive_hard_limit=2,
        cooldown_base_s=120.0,
        cooldown_max_s=600.0,
    ),
    WhitelistModelSpec(
        canonical_id="gpt-6.2-astra",
        aliases=("gpt-6.2-astra",),
        rank=RANK_GPT_62_ASTRA,
        family="gpt_astra",
        ttft_timeout_s=75.0,
        prewarm_ttft_timeout_s=75.0,
        chunk_idle_timeout_s=45.0,
        window_seconds=600.0,
        max_samples=6,
        min_samples=3,
        error_rate_threshold=0.34,
        consecutive_hard_limit=2,
        cooldown_base_s=120.0,
        cooldown_max_s=600.0,
    ),
    WhitelistModelSpec(
        canonical_id="gpt-6.3-astra",
        aliases=("gpt-6.3-astra",),
        rank=RANK_GPT_63_ASTRA,
        family="gpt_astra",
        ttft_timeout_s=75.0,
        prewarm_ttft_timeout_s=75.0,
        chunk_idle_timeout_s=45.0,
        window_seconds=600.0,
        max_samples=6,
        min_samples=3,
        error_rate_threshold=0.34,
        consecutive_hard_limit=2,
        cooldown_base_s=120.0,
        cooldown_max_s=600.0,
    ),
)

CANONICAL_BY_ALIAS: Dict[str, WhitelistModelSpec] = {}
SPEC_BY_CANONICAL: Dict[str, WhitelistModelSpec] = {}
for _spec in WHITELIST_SPECS:
    SPEC_BY_CANONICAL[_spec.canonical_id] = _spec
    for _alias in _spec.aliases:
        CANONICAL_BY_ALIAS[_alias.lower()] = _spec

WHITELIST_CANONICAL_IDS: Tuple[str, ...] = tuple(s.canonical_id for s in WHITELIST_SPECS)
WHITELIST_ACCEPTED_INPUT_IDS: Tuple[str, ...] = tuple(
    alias for s in WHITELIST_SPECS for alias in s.aliases
)


class WhitelistValidationError(ValueError):
    """Raised immediately when a caller requests a model outside the 5-model whitelist."""


def resolve_whitelist_model(model_id: str) -> WhitelistModelSpec:
    key = (model_id or "").strip().lower()
    spec = CANONICAL_BY_ALIAS.get(key)
    if spec is None:
        raise WhitelistValidationError(
            f"Model '{model_id}' is blocked by the v1.5.0 5-Model Whitelist policy. "
            f"Permitted models: {list(WHITELIST_ACCEPTED_INPUT_IDS)}"
        )
    return spec


# ---------------------------------------------------------------------------
# Per-Channel Runtime Capability & Dialect Fingerprint Cache
# ---------------------------------------------------------------------------

@dataclass
class ChannelCapabilities:
    wire_model_slug: str
    relay_rejects_ultra: bool = False
    strip_stream_options: bool = False
    responses_api_unsupported: bool = False
    cot_starved_on_ping: bool = False
    opaque_cot_stripped: bool = False
    reports_kv_cache: bool = False
    supports_vision: Optional[bool] = None
    non_sticky_key_pool: bool = False
    cot_truncated_seen: bool = False
    upstream_300s_wall_seen: bool = False
    last_ttft_ms: Optional[int] = None
    max_tokens_cap: Optional[int] = None


class ChannelProfileStore:
    """Thread-safe runtime profile cache for the 5 whitelisted external channels."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._profiles: Dict[str, ChannelCapabilities] = {
            s.canonical_id: ChannelCapabilities(wire_model_slug=s.canonical_id)
            for s in WHITELIST_SPECS
        }

    def get(self, canonical_id: str) -> ChannelCapabilities:
        with self._lock:
            return self._profiles[canonical_id]

    def update(self, canonical_id: str, **kwargs: Any) -> ChannelCapabilities:
        with self._lock:
            prof = self._profiles[canonical_id]
            for k, v in kwargs.items():
                if hasattr(prof, k):
                    setattr(prof, k, v)
            return prof

    def reset_all(self) -> None:
        with self._lock:
            self._profiles = {
                s.canonical_id: ChannelCapabilities(wire_model_slug=s.canonical_id)
                for s in WHITELIST_SPECS
            }

    def snapshot_dict(self) -> Dict[str, Dict[str, Any]]:
        with self._lock:
            out: Dict[str, Dict[str, Any]] = {}
            for cid, p in self._profiles.items():
                out[cid] = {
                    "wire_model_slug": p.wire_model_slug,
                    "relay_rejects_ultra": p.relay_rejects_ultra,
                    "strip_stream_options": p.strip_stream_options,
                    "responses_api_unsupported": p.responses_api_unsupported,
                    "cot_starved_on_ping": p.cot_starved_on_ping,
                    "opaque_cot_stripped": p.opaque_cot_stripped,
                    "reports_kv_cache": p.reports_kv_cache,
                    "supports_vision": p.supports_vision,
                    "non_sticky_key_pool": p.non_sticky_key_pool,
                    "cot_truncated_seen": p.cot_truncated_seen,
                    "last_ttft_ms": p.last_ttft_ms,
                    "max_tokens_cap": p.max_tokens_cap,
                }
            return out


# ---------------------------------------------------------------------------
# Reasoning Effort & Sampling Parameter Sanitizer (PRD Table 2.2)
# ---------------------------------------------------------------------------

DEEPSEEK_GEAR_TABLE: Dict[str, Dict[str, Any]] = {
    "G0": {"thinking": False, "effort_str": "none", "effort_int": None, "top_p": 1.0, "min_max_tokens": 8_192},
    "G1": {"thinking": True, "effort_str": "low", "effort_int": 25, "top_p": 0.95, "min_max_tokens": 32_768},
    "G2": {"thinking": True, "effort_str": "high", "effort_int": 75, "top_p": 0.95, "min_max_tokens": 65_536},
    "G3": {"thinking": True, "effort_str": "max", "effort_int": 100, "top_p": 0.95, "min_max_tokens": 128_000},
}

SOL_GEAR_TABLE: Dict[str, Dict[str, Any]] = {
    "G0": {"effort_str": "low", "min_max_tokens": 16_384},
    "G1": {"effort_str": "medium", "min_max_tokens": 65_536},
    "G2": {"effort_str": "high", "min_max_tokens": 65_536},
    "G3": {"effort_str": "high", "min_max_tokens": 65_536},  # Sol caps at "high"; no G3
}


def build_sanitized_chat_payload(
    *,
    spec: WhitelistModelSpec,
    profile: ChannelCapabilities,
    messages: List[Dict[str, Any]],
    gear: str = "G2",
    is_ping: bool = False,
    is_anchor_prewarm: bool = False,
    wire_dialect: str = "OPENAI_RELAY",
    tools: Optional[List[Dict[str, Any]]] = None,
    tool_choice: Optional[Any] = None,
    requested_max_tokens: Optional[int] = None,
    raw_extra_params: Optional[Dict[str, Any]] = None,
    sticky_user_tag: Optional[str] = None,
    stream: bool = True,
) -> Tuple[Dict[str, Any], Dict[str, Any]]:
    """
    Constructs a strictly compliant `/chat/completions` JSON body according to PRD Section 2.2.
    Returns `(payload_dict, audit_meta_dict)`.
    """
    g_key = (gear or "G2").upper()
    if g_key not in ("G0", "G1", "G2", "G3"):
        g_key = "G2"

    sanitized_notes: List[str] = []
    body: Dict[str, Any] = {
        # Always lock outbound model slug to single canonical wire slug to prevent sticky hash split!
        "model": profile.wire_model_slug,
        "messages": messages,
        "stream": stream,
    }
    if stream and not profile.strip_stream_options:
        body["stream_options"] = {"include_usage": True}

    if tools is not None:
        body["tools"] = tools
        if tool_choice is not None:
            body["tool_choice"] = tool_choice

    if sticky_user_tag:
        body["user"] = sticky_user_tag

    # Inspect and scrub forbidden raw overrides (`persistent`, `deadline`, `"none"`, etc.)
    if raw_extra_params:
        raw_eff = str(raw_extra_params.get("reasoning_effort") or "").lower()
        if raw_eff == "persistent" or raw_extra_params.get("mode") == "persistent" or "deadline" in raw_extra_params:
            sanitized_notes.append("blocked_persistent_mode")
        if spec.family in ("gpt_sol", "gpt_astra"):
            if "temperature" in raw_extra_params or "top_p" in raw_extra_params:
                sanitized_notes.append("stripped_gpt6_sampling_params")
            if raw_eff == "none":
                sanitized_notes.append("blocked_gpt6_none_effort")

    effective_effort = ""

    if spec.family == "deepseek":
        if is_ping:
            ds_cfg = DEEPSEEK_GEAR_TABLE["G0"]
            max_tok = 4096 if profile.cot_starved_on_ping else int(requested_max_tokens or 256)
        else:
            ds_cfg = DEEPSEEK_GEAR_TABLE[g_key]
            floor_tok = 1 if is_anchor_prewarm else ds_cfg["min_max_tokens"]
            max_tok = int(requested_max_tokens) if (is_anchor_prewarm and requested_max_tokens) else max(
                floor_tok, int(requested_max_tokens or floor_tok)
            )

        body["temperature"] = 1.0
        body["top_p"] = ds_cfg["top_p"]
        if wire_dialect in ("SELF_HOSTED_RAW", "vllm_native"):
            if ds_cfg["thinking"] and ds_cfg["effort_int"] is not None:
                body["reasoning_effort"] = ds_cfg["effort_int"]
                body["chat_template_kwargs"] = {"thinking": True, "reasoning_effort": ds_cfg["effort_int"]}
                effective_effort = str(ds_cfg["effort_int"])
            else:
                body["chat_template_kwargs"] = {"thinking": False}
                effective_effort = "disabled"
        else:
            body["thinking"] = {"type": "enabled" if ds_cfg["thinking"] else "disabled"}
            if ds_cfg["thinking"]:
                body["reasoning_effort"] = ds_cfg["effort_str"]
                effective_effort = ds_cfg["effort_str"]
            else:
                effective_effort = "disabled"

    elif spec.family == "gpt_sol":
        # Explicitly ensure `thinking`, `temperature`, and `top_p` are NEVER present!
        if is_ping:
            effective_effort = "low"
            max_tok = 4096 if profile.cot_starved_on_ping else int(requested_max_tokens or 1024)
        else:
            sol_cfg = SOL_GEAR_TABLE[g_key]
            effective_effort = sol_cfg["effort_str"]
            floor_tok = sol_cfg["min_max_tokens"]
            max_tok = max(floor_tok, int(requested_max_tokens or floor_tok))
        body["reasoning_effort"] = effective_effort

    else:
        # `gpt_astra` (gpt-6-astra, gpt-6.2-astra, gpt-6.3-astra):
        # Ping ALWAYS uses "low" (never "ultra"!); Business tickets ALWAYS lock to "ultra"
        # (auto-downgraded to "max" if `profile.relay_rejects_ultra` is set).
        if is_ping:
            effective_effort = "low"
            max_tok = 4096 if profile.cot_starved_on_ping else int(requested_max_tokens or 1024)
        else:
            if profile.relay_rejects_ultra:
                effective_effort = "max"
                sanitized_notes.append("preset_ultra_to_max_fallback")
            else:
                effective_effort = "ultra"
            floor_tok = 128_000
            max_tok = max(floor_tok, int(requested_max_tokens or floor_tok))
        body["reasoning_effort"] = effective_effort

    if profile.max_tokens_cap and max_tok > profile.max_tokens_cap:
        max_tok = profile.max_tokens_cap
        sanitized_notes.append(f"capped_max_tokens_{max_tok}")

    body["max_tokens"] = max_tok

    # Final defensive sweep for GPT-6.x invariants (AC 2)
    if spec.family in ("gpt_sol", "gpt_astra"):
        for forbidden_key in ("temperature", "top_p", "thinking"):
            body.pop(forbidden_key, None)
        if body.get("reasoning_effort") in ("none", "persistent", "", None):
            body["reasoning_effort"] = "low" if is_ping else ("high" if spec.family == "gpt_sol" else "ultra")

    return body, {
        "effective_gear": "G0" if is_ping else g_key,
        "effective_effort": effective_effort,
        "sanitized_notes": sanitized_notes,
    }


# ---------------------------------------------------------------------------
# Three-Bucket Fault Classifier & Pseudo-200 Detector (PRD Section 3.4)
# ---------------------------------------------------------------------------

FaultBucket = Literal["NONE", "CHANNEL_FAULT", "TICKET_SEMANTIC_FAULT", "PAYLOAD_FATAL"]

GATEWAY_SOFT_ERROR_RE = re.compile(
    r"(upstream\s+error|bad\s+gateway|quota\s+exceeded|rate\s+limit|"
    r"channel\s+unavailable|no\s+available\s+channel|model_not_found|"
    r"service\s+unavailable|insufficient_quota|bad_response_status_code)",
    re.IGNORECASE,
)

PAYLOAD_FATAL_RE = re.compile(
    r"(context_length_exceeded|maximum\s+context\s+length|prompt\s+is\s+too\s+long|"
    r"too\s+many\s+tokens|reduce\s+the\s+length|invalid_image|image.*corrupt|"
    r"could\s+not\s+process\s+image|unsupported\s+image)",
    re.IGNORECASE,
)


@dataclass
class FaultClassification:
    bucket: FaultBucket
    weight: float
    is_hard_channel_error: bool
    reason_code: str
    detail: str
    cot_truncated: bool = False


def classify_http_or_stream_error(http_status: int, err_text: str, reason_hint: str = "") -> FaultClassification:
    low = (err_text or "").lower()
    if http_status in (400, 413, 422) and PAYLOAD_FATAL_RE.search(err_text or ""):
        return FaultClassification(
            bucket="PAYLOAD_FATAL",
            weight=0.0,
            is_hard_channel_error=False,
            reason_code="context_or_payload_fatal",
            detail=(err_text or "")[:300],
        )
    if http_status == 429:
        return FaultClassification(
            bucket="CHANNEL_FAULT",
            weight=0.6,
            is_hard_channel_error=False,
            reason_code="http_429_rate_limit",
            detail=(err_text or "")[:240],
        )
    code = reason_hint or (f"http_{http_status}" if http_status else "transport_error")
    return FaultClassification(
        bucket="CHANNEL_FAULT",
        weight=1.0,
        is_hard_channel_error=True,
        reason_code=code,
        detail=(err_text or "")[:260],
    )


def classify_200_completion(
    *,
    has_choices: bool,
    content: str,
    reasoning_content: str,
    tool_calls: List[Dict[str, Any]],
    finish_reason: str,
    usage: Optional[Dict[str, Any]],
    is_anchor_prewarm: bool = False,
) -> FaultClassification:
    """Inspects an HTTP 200 completion for Pseudo-200 Soft Faults (PRD Section 3.4)."""
    if not has_choices:
        return FaultClassification(
            bucket="CHANNEL_FAULT",
            weight=1.0,
            is_hard_channel_error=True,
            reason_code="pseudo_200_missing_choices",
            detail="HTTP 200 payload missing choices array.",
        )

    # Anchor prewarm (`max_tokens=1`) intentionally stops after 1 token (often inside CoT)
    if is_anchor_prewarm:
        return FaultClassification("NONE", 0.0, False, "ok", "")

    clean_txt = (content or "").strip()
    if not clean_txt and not tool_calls:
        c_det = (usage or {}).get("completion_tokens_details") or {}
        r_toks = int(c_det.get("reasoning_tokens") or (usage or {}).get("reasoning_tokens") or 0)
        is_cot_starved = bool(finish_reason == "length" or r_toks > 0 or reasoning_content)
        return FaultClassification(
            bucket="CHANNEL_FAULT",
            weight=1.0,
            is_hard_channel_error=True,
            reason_code="pseudo_200_cot_exhausted_empty" if is_cot_starved else "pseudo_200_empty_body",
            detail="HTTP 200 returned empty content and empty tool_calls.",
            cot_truncated=is_cot_starved,
        )

    # Validate every tool_call's `function.arguments` is valid JSON object (dict)
    for idx, tc in enumerate(tool_calls):
        fn = tc.get("function") if isinstance(tc, dict) else None
        raw_args = (fn or {}).get("arguments")
        if not isinstance(raw_args, str):
            if isinstance(raw_args, dict):
                continue
            return FaultClassification(
                bucket="CHANNEL_FAULT",
                weight=1.0,
                is_hard_channel_error=True,
                reason_code="pseudo_200_malformed_tool_json",
                detail=f"tool_calls[{idx}].function.arguments is not a JSON string.",
            )
        try:
            parsed_args = json.loads(raw_args) if raw_args.strip() else {}
        except Exception as exc:
            return FaultClassification(
                bucket="CHANNEL_FAULT",
                weight=1.0,
                is_hard_channel_error=True,
                reason_code="pseudo_200_malformed_tool_json",
                detail=f"tool_calls[{idx}].function.arguments JSON parse error: {exc}",
            )
        if not isinstance(parsed_args, dict):
            return FaultClassification(
                bucket="CHANNEL_FAULT",
                weight=1.0,
                is_hard_channel_error=True,
                reason_code="pseudo_200_tool_args_not_dict",
                detail=f"tool_calls[{idx}].function.arguments parsed to {type(parsed_args).__name__}, expected dict.",
            )

    # Short plaintext gateway error disguised as assistant reply
    if not tool_calls and len(clean_txt) < 160 and GATEWAY_SOFT_ERROR_RE.search(clean_txt):
        return FaultClassification(
            bucket="CHANNEL_FAULT",
            weight=1.0,
            is_hard_channel_error=True,
            reason_code="pseudo_200_gateway_error_string",
            detail=f"Gateway error pattern in short 200 body: {clean_txt[:140]}",
        )

    return FaultClassification("NONE", 0.0, False, "ok", "")


# ---------------------------------------------------------------------------
# Two-Stage Monotonic Semantic SSE Transport (`http.client`)
# ---------------------------------------------------------------------------

@dataclass
class SSEResult:
    ok: bool
    http_status: int
    model: str
    content: str
    reasoning_content: str
    tool_calls: List[Dict[str, Any]]
    finish_reason: str
    usage: Dict[str, Any]
    usage_estimated: bool
    ttft_ms: Optional[int]
    elapsed_ms: int
    fault: FaultClassification
    self_healed_notes: List[str] = field(default_factory=list)


def _estimate_usage(messages: List[Dict[str, Any]], content: str, reasoning: str, tool_calls: List[Dict[str, Any]]) -> Dict[str, Any]:
    in_bytes = len(json.dumps(messages, ensure_ascii=False).encode("utf-8"))
    cot_bytes = len((reasoning or "").encode("utf-8"))
    out_bytes = len((content or "").encode("utf-8")) + len(json.dumps(tool_calls, ensure_ascii=False).encode("utf-8")) + cot_bytes
    p_tok = max(1, in_bytes // 4)
    r_tok = cot_bytes // 4
    c_tok = max(1, out_bytes // 4)
    return {
        "prompt_tokens": p_tok,
        "completion_tokens": c_tok,
        "total_tokens": p_tok + c_tok,
        "completion_tokens_details": {"reasoning_tokens": r_tok},
    }


def _set_active_socket_timeout(conn: Any, resp: Any, timeout_s: float) -> None:
    sock = getattr(conn, "sock", None)
    if sock is None and resp is not None:
        fp_obj = getattr(resp, "fp", None)
        raw_io = getattr(fp_obj, "raw", fp_obj)
        sock = getattr(raw_io, "_sock", None)
    if sock is not None and hasattr(sock, "settimeout"):
        try:
            sock.settimeout(timeout_s)
        except OSError:
            pass


def _build_soft_deadline_fault(
    *,
    soft_total_deadline_s: float,
    proved_alive_cot: bool,
    endpoint_label: str,
) -> FaultClassification:
    """
    Distinguishes a genuinely unresponsive channel from a healthy channel actively executing
    a heavy reasoning chain (`HTTP 200` + live CoT/in_progress events) that hit the single-call
    MCP safety ceiling (`soft_total_deadline_s`).
    - When `proved_alive_cot` is True: returns `TICKET_SEMANTIC_FAULT` (`weight=0.0`) so the
      ticket can escalate/report cleanly WITHOUT falsely tripping the channel's global breaker!
    """
    if proved_alive_cot:
        return FaultClassification(
            bucket="TICKET_SEMANTIC_FAULT",
            weight=0.0,
            is_hard_channel_error=False,
            reason_code="heavy_cot_deadline_exceeded",
            detail=(
                f"{endpoint_label} channel healthy (HTTP 200, active CoT), single-ticket thinking "
                f"exceeded {soft_total_deadline_s}s safety budget (exempted from channel breaker)."
            ),
            cot_truncated=True,
        )
    return FaultClassification(
        bucket="CHANNEL_FAULT",
        weight=1.0,
        is_hard_channel_error=True,
        reason_code="total_stream_deadline_exceeded",
        detail=f"{endpoint_label} stream exceeded {soft_total_deadline_s}s MCP safety budget without active CoT.",
    )


_UPSTREAM_STREAM_WALL_MARKERS: Tuple[str, ...] = (
    "context deadline exceeded",
    "client.timeout",
    "while reading body",
    "context cancellation while reading",
    "stream timeout",
    "gateway timeout",
    "deadline_exceeded",
)


def _is_upstream_stream_wall_timeout(err_text: str, elapsed_s: float, proved_alive: bool) -> bool:
    """
    Detects when an upstream Go/Rust proxy (e.g. `http.Client{Timeout: 300 * time.Second}`)
    forcibly severs an actively streaming `/v1/responses` or `/chat/completions` connection
    after the channel already returned `HTTP 200` and delivered live semantic/CoT tokens.
    """
    if not proved_alive:
        return False
    low = (err_text or "").lower()
    if any(m in low for m in _UPSTREAM_STREAM_WALL_MARKERS):
        return True
    return elapsed_s >= 235.0


def _execute_single_sse_attempt(
    *,
    base_url: str,
    api_key: str,
    payload: Dict[str, Any],
    ttft_timeout_s: float,
    chunk_idle_timeout_s: float,
    soft_total_deadline_s: Optional[float] = None,
    allow_partial_text_salvage: bool = False,
    extra_headers: Optional[Dict[str, str]] = None,
    is_anchor_prewarm: bool = False,
    on_first_token_cb: Optional[Callable[[int], None]] = None,
    conn_factory: Optional[Callable[[str, int, float, bool], Any]] = None,
) -> Tuple[int, Optional[Dict[str, Any]], Optional[SSEResult]]:
    """
    Executes one raw HTTP POST `/chat/completions` over `http.client`.
    Returns `(http_status, non_200_error_dict, sse_result_if_handled)`.
    """
    parsed = urllib.parse.urlparse(f"{base_url.rstrip('/')}/chat/completions")
    host = parsed.hostname or "127.0.0.1"
    is_tls = parsed.scheme == "https"
    port = parsed.port or (443 if is_tls else 80)
    path = parsed.path or "/v1/chat/completions"
    if parsed.query:
        path = f"{path}?{parsed.query}"

    t_start = time.monotonic()
    body_bytes = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    headers = {
        "Authorization": f"Bearer {api_key}",
        "Content-Type": "application/json",
        "Accept": "text/event-stream, application/json",
        "Connection": "close",
    }
    if extra_headers:
        headers.update(extra_headers)

    conn: Optional[Any] = None
    try:
        if conn_factory is not None:
            conn = conn_factory(host, port, min(ttft_timeout_s, 15.0), is_tls)
        elif is_tls:
            conn = http.client.HTTPSConnection(host, port, timeout=min(ttft_timeout_s, 15.0), context=ssl.create_default_context())
        else:
            conn = http.client.HTTPConnection(host, port, timeout=min(ttft_timeout_s, 15.0))

        conn.connect()
        # Enforce Phase-1 TTFT deadline across request write + response headers!
        rem_connect = ttft_timeout_s - (time.monotonic() - t_start)
        if rem_connect <= 0:
            raise socket.timeout("ttft_timeout before request write")
        conn.timeout = rem_connect
        _set_active_socket_timeout(conn, None, rem_connect)

        conn.request("POST", path, body=body_bytes, headers=headers)
        resp = conn.getresponse()
        http_status = resp.status
        content_type = (resp.getheader("Content-Type") or "").lower()

        if not (200 <= http_status < 300):
            raw_err = resp.read(65_536).decode("utf-8", errors="replace")
            try:
                err_obj = json.loads(raw_err)
            except Exception:
                err_obj = {"raw_error": raw_err}
            return http_status, err_obj, None

        # Fallback branch if upstream ignored `stream=True` and returned plain `application/json`
        if "text/event-stream" not in content_type and not payload.get("stream", True):
            rem = ttft_timeout_s - (time.monotonic() - t_start)
            if rem <= 0:
                raise socket.timeout("ttft_timeout")
            _set_active_socket_timeout(conn, resp, max(0.1, rem))
            raw_body = resp.read().decode("utf-8", errors="replace")
            elapsed_ms = int(round((time.monotonic() - t_start) * 1000))
            data = json.loads(raw_body) if raw_body.strip() else {}
            if isinstance(data, dict) and "error" in data and not data.get("choices"):
                err_str = json.dumps(data["error"], ensure_ascii=False)
                fault = classify_http_or_stream_error(200, err_str, "stream_embedded_error")
                return 200, None, SSEResult(False, 200, str(payload.get("model")), "", "", [], "", {}, False, None, elapsed_ms, fault)
            choices = (data.get("choices") or []) if isinstance(data, dict) else []
            msg = (choices[0].get("message") or {}) if choices else {}
            txt = msg.get("content") or ""
            r_txt = msg.get("reasoning_content") or msg.get("reasoning") or ""
            tcs = msg.get("tool_calls") or []
            fin = (choices[0].get("finish_reason") or "") if choices else ""
            u_obj = data.get("usage") if isinstance(data, dict) else None
            fault = classify_200_completion(
                has_choices=bool(choices),
                content=txt,
                reasoning_content=r_txt,
                tool_calls=tcs,
                finish_reason=fin,
                usage=u_obj,
                is_anchor_prewarm=is_anchor_prewarm,
            )
            est = u_obj is None
            final_u = u_obj if isinstance(u_obj, dict) else _estimate_usage(payload["messages"], txt, r_txt, tcs)
            return 200, None, SSEResult(
                ok=(fault.bucket == "NONE"),
                http_status=200,
                model=str(data.get("model") or payload.get("model")),
                content=txt,
                reasoning_content=r_txt,
                tool_calls=tcs,
                finish_reason=fin,
                usage=final_u,
                usage_estimated=est,
                ttft_ms=elapsed_ms,
                elapsed_ms=elapsed_ms,
                fault=fault,
            )

        # True Two-Stage Monotonic Semantic SSE Stream Parser!
        last_semantic_mono: Optional[float] = None
        ttft_ms: Optional[int] = None
        actual_model = str(payload.get("model") or "")
        content_parts: List[str] = []
        reasoning_parts: List[str] = []
        tc_accum: Dict[int, Dict[str, Any]] = {}
        finish_reason = ""
        usage_obj: Optional[Dict[str, Any]] = None
        saw_done = False
        saw_any_choices_chunk = False
        non_sse_buffer: List[str] = []

        def _try_salvage_streamed_text(note_tag: str, tail_notice: str) -> Optional[SSEResult]:
            if not allow_partial_text_salvage or tc_accum:
                return None
            txt_so_far = "".join(content_parts).strip()
            if len(txt_so_far) < 80:
                return None
            r_so_far = "".join(reasoning_parts)
            el_ms = int(round((time.monotonic() - t_start) * 1000))
            u_final = usage_obj if usage_obj is not None else _estimate_usage(payload["messages"], txt_so_far, r_so_far, [])
            return SSEResult(
                ok=True,
                http_status=200,
                model=actual_model,
                content=f"{txt_so_far}\n\n{tail_notice}",
                reasoning_content=r_so_far,
                tool_calls=[],
                finish_reason=note_tag,
                usage=u_final,
                usage_estimated=(usage_obj is None),
                ttft_ms=ttft_ms if ttft_ms is not None else el_ms,
                elapsed_ms=el_ms,
                fault=FaultClassification("NONE", 0.0, False, "ok_salvaged", note_tag),
                self_healed_notes=[note_tag],
            )

        while True:
            now_mono = time.monotonic()
            total_elapsed = now_mono - t_start
            if soft_total_deadline_s is not None and total_elapsed >= soft_total_deadline_s:
                salvaged = _try_salvage_streamed_text(
                    "soft_deadline_harvested",
                    f"> *(流式保护：已达单次工具安全时限 {int(soft_total_deadline_s)}s，已无损收割上述流式正文)*",
                )
                if salvaged is not None:
                    return 200, None, salvaged
                elapsed_ms = int(round(total_elapsed * 1000))
                proved_alive = (ttft_ms is not None) or bool(reasoning_parts) or bool(content_parts)
                fault = _build_soft_deadline_fault(
                    soft_total_deadline_s=soft_total_deadline_s,
                    proved_alive_cot=proved_alive,
                    endpoint_label="Chat SSE",
                )
                return 200, None, SSEResult(False, 200, actual_model, "", "".join(reasoning_parts), [], "", {}, False, ttft_ms, elapsed_ms, fault)

            if last_semantic_mono is None:
                rem = ttft_timeout_s - total_elapsed
                if rem <= 0:
                    elapsed_ms = int(round(total_elapsed * 1000))
                    fault = FaultClassification(
                        bucket="CHANNEL_FAULT",
                        weight=1.0,
                        is_hard_channel_error=True,
                        reason_code="ttft_timeout",
                        detail=f"No semantic token received within TTFT watchdog ({ttft_timeout_s}s).",
                    )
                    return 200, None, SSEResult(False, 200, actual_model, "", "", [], "", {}, False, None, elapsed_ms, fault)
            else:
                rem = chunk_idle_timeout_s - (now_mono - last_semantic_mono)
                if rem <= 0:
                    elapsed_ms = int(round(total_elapsed * 1000))
                    fault = FaultClassification(
                        bucket="CHANNEL_FAULT",
                        weight=1.0,
                        is_hard_channel_error=True,
                        reason_code="chunk_idle_timeout",
                        detail=f"SSE semantic stream stalled for >{chunk_idle_timeout_s}s.",
                    )
                    return 200, None, SSEResult(False, 200, actual_model, "", "", [], "", {}, False, ttft_ms, elapsed_ms, fault)

            if soft_total_deadline_s is not None:
                rem = min(rem, max(0.05, soft_total_deadline_s - total_elapsed))

            _set_active_socket_timeout(conn, resp, max(0.05, rem))
            try:
                # CRITICAL: Must read via `resp.readline()` (which decodes HTTP `Transfer-Encoding: chunked`)
                # rather than `resp.fp.readline()` (which exposes raw `\r\n<hex>\r\n` chunk boundaries mid-JSON!).
                raw_line = resp.readline() if hasattr(resp, "readline") else resp.fp.readline()
            except (socket.timeout, TimeoutError):
                # Do NOT resume `BufferedReader` after a socket timeout; evaluate which deadline fired and exit cleanly!
                now_to = time.monotonic()
                el_to = now_to - t_start
                if soft_total_deadline_s is not None and el_to >= (soft_total_deadline_s - 0.05):
                    salvaged = _try_salvage_streamed_text(
                        "soft_deadline_harvested",
                        f"> *(流式保护：已达单次工具安全时限 {int(soft_total_deadline_s)}s，已无损收割上述流式正文)*",
                    )
                    if salvaged is not None:
                        return 200, None, salvaged
                    proved_alive = (ttft_ms is not None) or bool(reasoning_parts) or bool(content_parts)
                    fault = _build_soft_deadline_fault(
                        soft_total_deadline_s=soft_total_deadline_s,
                        proved_alive_cot=proved_alive,
                        endpoint_label="Chat SSE",
                    )
                    return 200, None, SSEResult(False, 200, actual_model, "", "".join(reasoning_parts), [], "", {}, False, ttft_ms, int(round(el_to * 1000)), fault)
                if last_semantic_mono is None:
                    fault = FaultClassification(
                        bucket="CHANNEL_FAULT",
                        weight=1.0,
                        is_hard_channel_error=True,
                        reason_code="ttft_timeout",
                        detail=f"No semantic token received within TTFT watchdog ({ttft_timeout_s}s).",
                    )
                    return 200, None, SSEResult(False, 200, actual_model, "", "", [], "", {}, False, None, int(round(el_to * 1000)), fault)
                fault = FaultClassification(
                    bucket="CHANNEL_FAULT",
                    weight=1.0,
                    is_hard_channel_error=True,
                    reason_code="chunk_idle_timeout",
                    detail=f"SSE semantic stream stalled for >{chunk_idle_timeout_s}s.",
                )
                return 200, None, SSEResult(False, 200, actual_model, "", "", [], "", {}, False, ttft_ms, int(round(el_to * 1000)), fault)

            if not raw_line:
                # EOF reached
                break

            line = raw_line.decode("utf-8", errors="replace").strip()
            if not line:
                continue
            if line.startswith(":"):
                # Anti-keepalive spoofing: ignore `: keep-alive` comments WITHOUT advancing clock!
                continue

            if not line.startswith("data:"):
                non_sse_buffer.append(line)
                continue

            data_str = line[5:].strip()
            if data_str == "[DONE]":
                saw_done = True
                break

            try:
                chunk = json.loads(data_str)
            except Exception as exc:
                elapsed_ms = int(round((time.monotonic() - t_start) * 1000))
                fault = FaultClassification(
                    bucket="CHANNEL_FAULT",
                    weight=1.0,
                    is_hard_channel_error=True,
                    reason_code="sse_corrupt_json_chunk",
                    detail=f"Malformed JSON in SSE data frame: {exc}",
                )
                return 200, None, SSEResult(False, 200, actual_model, "", "", [], "", {}, False, ttft_ms, elapsed_ms, fault)

            if not isinstance(chunk, dict):
                continue

            if "error" in chunk and chunk["error"]:
                salvaged = _try_salvage_streamed_text(
                    "upstream_stream_error_salvaged",
                    "> *(流式保护：上游中转网关在长连接尾段返回流超时中断，已无损保留上述已接收正文)*",
                )
                if salvaged is not None:
                    return 200, None, salvaged
                elapsed_ms = int(round((time.monotonic() - t_start) * 1000))
                err_txt = json.dumps(chunk["error"], ensure_ascii=False)
                fault = classify_http_or_stream_error(200, err_txt, "sse_inband_error")
                return 200, None, SSEResult(False, 200, actual_model, "", "", [], "", {}, False, ttft_ms, elapsed_ms, fault)

            if chunk.get("model"):
                actual_model = str(chunk["model"])
            if isinstance(chunk.get("usage"), dict) and chunk["usage"]:
                usage_obj = chunk["usage"]

            choices = chunk.get("choices")
            if not isinstance(choices, list) or not choices:
                continue

            saw_any_choices_chunk = True
            c0 = choices[0] if isinstance(choices[0], dict) else {}
            if c0.get("finish_reason"):
                finish_reason = str(c0["finish_reason"])

            delta = c0.get("delta") if isinstance(c0.get("delta"), dict) else (
                c0.get("message") if isinstance(c0.get("message"), dict) else {}
            )

            c_piece = delta.get("content") or ""
            r_piece = delta.get("reasoning_content") or delta.get("reasoning") or ""
            tc_deltas = delta.get("tool_calls") if isinstance(delta.get("tool_calls"), list) else []

            has_semantic = bool(c_piece) or bool(r_piece) or bool(tc_deltas)
            # Also count explicit `max_tokens=1` prewarm `finish_reason="length"` chunk if upstream stripped 1-tok CoT!
            if is_anchor_prewarm and finish_reason in ("length", "stop"):
                has_semantic = True

            if has_semantic:
                now_tok = time.monotonic()
                if last_semantic_mono is None:
                    ttft_ms = int(round((now_tok - t_start) * 1000))
                    if on_first_token_cb:
                        try:
                            on_first_token_cb(ttft_ms)
                        except Exception:
                            pass
                last_semantic_mono = now_tok

            if c_piece:
                content_parts.append(c_piece)
            if r_piece:
                reasoning_parts.append(r_piece)
            for tcd in tc_deltas:
                if not isinstance(tcd, dict):
                    continue
                idx = int(tcd.get("index") or 0)
                slot = tc_accum.setdefault(
                    idx,
                    {"id": "", "type": "function", "function": {"name": "", "arguments": ""}},
                )
                if tcd.get("id"):
                    slot["id"] = str(tcd["id"])
                if tcd.get("type"):
                    slot["type"] = str(tcd["type"])
                fn_d = tcd.get("function")
                if isinstance(fn_d, dict):
                    if fn_d.get("name"):
                        slot["function"]["name"] += str(fn_d["name"])
                    if fn_d.get("arguments"):
                        slot["function"]["arguments"] += str(fn_d["arguments"])

        elapsed_ms = int(round((time.monotonic() - t_start) * 1000))

        # Handle case where upstream returned non-SSE JSON despite Content-Type or missing stream support
        if not saw_any_choices_chunk and non_sse_buffer:
            joined = "\n".join(non_sse_buffer)
            try:
                plain = json.loads(joined)
                if isinstance(plain, dict) and "choices" in plain:
                    chs = plain.get("choices") or []
                    msg = (chs[0].get("message") or {}) if chs else {}
                    txt = msg.get("content") or ""
                    r_txt = msg.get("reasoning_content") or msg.get("reasoning") or ""
                    tcs = msg.get("tool_calls") or []
                    fin = (chs[0].get("finish_reason") or "") if chs else ""
                    u_obj = plain.get("usage") if isinstance(plain.get("usage"), dict) else None
                    fault = classify_200_completion(
                        has_choices=bool(chs),
                        content=txt,
                        reasoning_content=r_txt,
                        tool_calls=tcs,
                        finish_reason=fin,
                        usage=u_obj,
                        is_anchor_prewarm=is_anchor_prewarm,
                    )
                    est = u_obj is None
                    final_u = u_obj if u_obj else _estimate_usage(payload["messages"], txt, r_txt, tcs)
                    return 200, None, SSEResult(
                        ok=(fault.bucket == "NONE"),
                        http_status=200,
                        model=str(plain.get("model") or actual_model),
                        content=txt,
                        reasoning_content=r_txt,
                        tool_calls=tcs,
                        finish_reason=fin,
                        usage=final_u,
                        usage_estimated=est,
                        ttft_ms=elapsed_ms,
                        elapsed_ms=elapsed_ms,
                        fault=fault,
                    )
            except Exception:
                pass

        # Stream completeness check: missing `data: [DONE]` on SSE stream -> salvage if substantial pure text, else `CHANNEL_FAULT`!
        if not saw_done:
            salvaged = _try_salvage_streamed_text(
                "premature_eof_salvaged",
                "> *(流式保护：上游流未发送 [DONE] 提前关闭连接，已无损保留上述已接收正文)*",
            )
            if salvaged is not None:
                return 200, None, salvaged
            fault = FaultClassification(
                bucket="CHANNEL_FAULT",
                weight=1.0,
                is_hard_channel_error=True,
                reason_code="sse_premature_eof",
                detail="SSE stream terminated before receiving 'data: [DONE]' sentinel.",
            )
            return 200, None, SSEResult(False, 200, actual_model, "", "", [], finish_reason, {}, False, ttft_ms, elapsed_ms, fault)

        full_content = "".join(content_parts)
        full_reasoning = "".join(reasoning_parts)
        assembled_tcs = [tc_accum[k] for k in sorted(tc_accum.keys())]
        for idx, tc in enumerate(assembled_tcs):
            if not tc.get("id"):
                tc["id"] = f"call_{idx + 1}"

        fault = classify_200_completion(
            has_choices=saw_any_choices_chunk or is_anchor_prewarm,
            content=full_content,
            reasoning_content=full_reasoning,
            tool_calls=assembled_tcs,
            finish_reason=finish_reason,
            usage=usage_obj,
            is_anchor_prewarm=is_anchor_prewarm,
        )
        est = usage_obj is None
        final_usage = usage_obj if usage_obj is not None else _estimate_usage(
            payload["messages"], full_content, full_reasoning, assembled_tcs
        )
        return 200, None, SSEResult(
            ok=(fault.bucket == "NONE"),
            http_status=200,
            model=actual_model,
            content=full_content,
            reasoning_content=full_reasoning,
            tool_calls=assembled_tcs,
            finish_reason=finish_reason,
            usage=final_usage,
            usage_estimated=est,
            ttft_ms=ttft_ms if ttft_ms is not None else elapsed_ms,
            elapsed_ms=elapsed_ms,
            fault=fault,
        )
    except socket.timeout:
        elapsed_ms = int(round((time.monotonic() - t_start) * 1000))
        fault = FaultClassification(
            bucket="CHANNEL_FAULT",
            weight=1.0,
            is_hard_channel_error=True,
            reason_code="ttft_timeout",
            detail=f"Socket timed out waiting for response within {ttft_timeout_s}s.",
        )
        return 0, None, SSEResult(False, 0, str(payload.get("model")), "", "", [], "", {}, False, None, elapsed_ms, fault)
    except ConnectionRefusedError as exc:
        elapsed_ms = int(round((time.monotonic() - t_start) * 1000))
        fault = classify_http_or_stream_error(0, f"TCP connection refused ({host}:{port}): {exc}", "tcp_connect_refused")
        return 0, None, SSEResult(False, 0, str(payload.get("model")), "", "", [], "", {}, False, None, elapsed_ms, fault)
    except OSError as exc:
        elapsed_ms = int(round((time.monotonic() - t_start) * 1000))
        code_hint = "tcp_connect_error" if "resp" not in locals() else "sse_socket_io_error"
        fault = classify_http_or_stream_error(0, f"{type(exc).__name__}: {exc}", code_hint)
        return 0, None, SSEResult(False, 0, str(payload.get("model")), "", "", [], "", {}, False, None, elapsed_ms, fault)
    except Exception as exc:
        elapsed_ms = int(round((time.monotonic() - t_start) * 1000))
        fault = classify_http_or_stream_error(0, f"{type(exc).__name__}: {exc}", "client_stream_exception")
        return 0, None, SSEResult(False, 0, str(payload.get("model")), "", "", [], "", {}, False, None, elapsed_ms, fault)
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass


# ---------------------------------------------------------------------------
# Native Codex `/v1/responses` Wire Serializer & SSE Transport (GPT-6 Sol & Astra)
# ---------------------------------------------------------------------------

_DEFAULT_CODEX_BASE_INSTRUCTIONS = (
    "You are Codex, an agent based on GPT-6. You and the user share a workspace, "
    "and your job is to collaborate with them until their intended goal is achieved."
)
_CODEX_CATALOG_LOCK = threading.Lock()
_CODEX_CATALOG_MTIME: float = -1.0
_CODEX_CATALOG_PATH_CACHED: str = ""
_CODEX_BASE_INST_BY_SLUG: Dict[str, str] = {}


def _load_codex_catalog_base_instructions(model_slug: str) -> str:
    """
    Loads official Codex `base_instructions` for `model_slug` from `~/.codex/cc-switch-model-catalog.json`
    (required by ChatGPT Codex OAuth `/v1/responses` backends and cached in-memory for 94%+ KV prefix hits).
    Falls back cleanly if `~/.codex` is absent or inaccessible.
    """
    global _CODEX_CATALOG_MTIME, _CODEX_CATALOG_PATH_CACHED, _CODEX_BASE_INST_BY_SLUG
    cat_path = os.environ.get("CCSWITCH_CODEX_CATALOG_PATH") or os.path.expanduser(
        "~/.codex/cc-switch-model-catalog.json"
    )
    slug_key = (model_slug or "").strip()
    try:
        st = os.stat(cat_path)
        mtime = float(st.st_mtime)
        with _CODEX_CATALOG_LOCK:
            if cat_path != _CODEX_CATALOG_PATH_CACHED or mtime != _CODEX_CATALOG_MTIME:
                with open(cat_path, "r", encoding="utf-8", errors="replace") as f:
                    raw_cat = json.load(f)
                mapping: Dict[str, str] = {}
                for item in (raw_cat.get("models") or []) if isinstance(raw_cat, dict) else []:
                    if isinstance(item, dict):
                        s_val = str(item.get("slug") or "").strip()
                        b_val = str(item.get("base_instructions") or "").strip()
                        if s_val and b_val:
                            mapping[s_val] = b_val
                _CODEX_BASE_INST_BY_SLUG = mapping
                _CODEX_CATALOG_PATH_CACHED = cat_path
                _CODEX_CATALOG_MTIME = mtime
            hit = _CODEX_BASE_INST_BY_SLUG.get(slug_key)
            if hit:
                return hit
    except (OSError, ValueError, TypeError):
        pass
    return _DEFAULT_CODEX_BASE_INSTRUCTIONS


def _convert_content_parts_for_responses(raw_content: Any, part_type: str = "input_text") -> List[Dict[str, Any]]:
    if isinstance(raw_content, str):
        return [{"type": part_type, "text": raw_content}] if raw_content else []
    if isinstance(raw_content, list):
        parts: List[Dict[str, Any]] = []
        for p in raw_content:
            if isinstance(p, str) and p:
                parts.append({"type": part_type, "text": p})
            elif isinstance(p, dict):
                pt = str(p.get("type") or "")
                if pt in ("text", "input_text", "output_text"):
                    txt = str(p.get("text") or "")
                    if txt:
                        parts.append({"type": part_type, "text": txt})
                elif pt == "image_url" and part_type == "input_text":
                    img_obj = p.get("image_url")
                    url_val = img_obj.get("url") if isinstance(img_obj, dict) else str(img_obj or "")
                    if url_val:
                        parts.append({"type": "input_image", "image_url": url_val})
                elif pt == "input_image":
                    parts.append(dict(p))
        return parts
    if raw_content is not None:
        txt_fallback = str(raw_content)
        if txt_fallback:
            return [{"type": part_type, "text": txt_fallback}]
    return []


def build_sanitized_responses_payload(
    chat_payload: Dict[str, Any],
    *,
    spec: WhitelistModelSpec,
    is_ping: bool = False,
    explicit_max_tokens: Optional[int] = None,
    include_max_output_tokens: bool = True,
) -> Dict[str, Any]:
    """
    Translates a sanitized `/chat/completions` payload into Codex's native `/v1/responses` wire schema:
      - Locks top-level `instructions` to official Codex `base_instructions` (never overwritten by caller
        system prompts, preventing Codex OAuth backend rejections and preserving server-side prompt cache);
      - Maps caller `system` prompts to `role: "developer"` items inside `input`;
      - Maps `assistant` `tool_calls` and `tool` outputs to `function_call` / `function_call_output` items;
      - Flattens `tools` definitions to `/v1/responses` function schema and strips forbidden sampling fields.
    """
    wire_model = str(chat_payload.get("model") or spec.canonical_id)
    base_inst = _load_codex_catalog_base_instructions(wire_model)
    messages = chat_payload.get("messages") or []

    input_items: List[Dict[str, Any]] = []
    for msg in messages:
        if not isinstance(msg, dict):
            continue
        role = str(msg.get("role") or "user").lower()
        if role in ("system", "developer"):
            parts = _convert_content_parts_for_responses(msg.get("content"), "input_text")
            if parts:
                input_items.append({"type": "message", "role": "developer", "content": parts})
        elif role == "user":
            parts = _convert_content_parts_for_responses(msg.get("content"), "input_text")
            if parts:
                input_items.append({"type": "message", "role": "user", "content": parts})
        elif role == "assistant":
            parts = _convert_content_parts_for_responses(msg.get("content"), "output_text")
            if parts:
                input_items.append({"type": "message", "role": "assistant", "content": parts})
            tcs = msg.get("tool_calls")
            if isinstance(tcs, list):
                for idx, tc in enumerate(tcs):
                    if not isinstance(tc, dict):
                        continue
                    fn_obj = tc.get("function") if isinstance(tc.get("function"), dict) else {}
                    fn_name = str(fn_obj.get("name") or tc.get("name") or "").strip()
                    if not fn_name:
                        continue
                    raw_args = fn_obj.get("arguments") if "arguments" in fn_obj else tc.get("arguments", "{}")
                    args_str = raw_args if isinstance(raw_args, str) else json.dumps(raw_args or {}, ensure_ascii=False)
                    input_items.append({
                        "type": "function_call",
                        "call_id": str(tc.get("id") or tc.get("call_id") or f"call_{idx + 1}"),
                        "name": fn_name,
                        "arguments": args_str,
                    })
        elif role == "tool":
            input_items.append({
                "type": "function_call_output",
                "call_id": str(msg.get("tool_call_id") or "call_1"),
                "output": str(msg.get("content") or ""),
            })

    if not input_items:
        input_items.append({
            "type": "message",
            "role": "user",
            "content": [{"type": "input_text", "text": "Hello"}],
        })

    eff = str(chat_payload.get("reasoning_effort") or ("low" if is_ping else "high"))
    if eff in ("none", "persistent", ""):
        eff = "low" if is_ping else ("high" if spec.family == "gpt_sol" else "ultra")

    resp_body: Dict[str, Any] = {
        "model": wire_model,
        "instructions": base_inst,
        "input": input_items,
        "reasoning": {"effort": eff, "summary": "auto"},
        "stream": bool(chat_payload.get("stream", True)),
    }

    raw_tools = chat_payload.get("tools")
    if isinstance(raw_tools, list) and raw_tools:
        flat_tools: List[Dict[str, Any]] = []
        for t in raw_tools:
            if not isinstance(t, dict):
                continue
            if t.get("type") == "function" and isinstance(t.get("function"), dict):
                fn = t["function"]
                t_entry: Dict[str, Any] = {"type": "function", "name": str(fn.get("name") or "")}
                if fn.get("description"):
                    t_entry["description"] = fn["description"]
                if fn.get("parameters") is not None:
                    t_entry["parameters"] = fn["parameters"]
                flat_tools.append(t_entry)
            else:
                flat_tools.append(dict(t))
        if flat_tools:
            resp_body["tools"] = flat_tools
            tc_val = chat_payload.get("tool_choice")
            if tc_val is not None:
                if isinstance(tc_val, dict) and isinstance(tc_val.get("function"), dict):
                    resp_body["tool_choice"] = {"type": "function", "name": tc_val["function"].get("name")}
                else:
                    resp_body["tool_choice"] = tc_val

    if include_max_output_tokens:
        if is_ping:
            resp_body["max_output_tokens"] = int(chat_payload.get("max_tokens") or 1024)
        elif explicit_max_tokens is not None and int(explicit_max_tokens) > 0:
            resp_body["max_output_tokens"] = int(explicit_max_tokens)

    return resp_body


def _normalize_responses_usage(raw_u: Optional[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
    if not isinstance(raw_u, dict) or not raw_u:
        return None
    if "prompt_tokens" in raw_u and "completion_tokens" in raw_u:
        return raw_u
    in_tok = int(raw_u.get("input_tokens") or raw_u.get("prompt_tokens") or 0)
    out_tok = int(raw_u.get("output_tokens") or raw_u.get("completion_tokens") or 0)
    tot_tok = int(raw_u.get("total_tokens") or (in_tok + out_tok))
    in_det = raw_u.get("input_tokens_details") if isinstance(raw_u.get("input_tokens_details"), dict) else {}
    out_det = raw_u.get("output_tokens_details") if isinstance(raw_u.get("output_tokens_details"), dict) else {}
    norm: Dict[str, Any] = {
        "prompt_tokens": in_tok,
        "completion_tokens": out_tok,
        "total_tokens": tot_tok,
        "completion_tokens_details": {
            "reasoning_tokens": int(out_det.get("reasoning_tokens") or raw_u.get("reasoning_tokens") or 0),
        },
    }
    if "cached_tokens" in in_det:
        norm["prompt_tokens_details"] = {"cached_tokens": int(in_det.get("cached_tokens") or 0)}
    return norm


def _extract_responses_output_items(
    output_list: Any,
) -> Tuple[List[str], List[str], List[Dict[str, Any]]]:
    c_parts: List[str] = []
    comm_parts: List[str] = []
    r_parts: List[str] = []
    t_calls: List[Dict[str, Any]] = []
    if not isinstance(output_list, list):
        return c_parts, r_parts, t_calls
    for idx, item in enumerate(output_list):
        if not isinstance(item, dict):
            continue
        itype = str(item.get("type") or "")
        if itype == "message":
            is_comm = str(item.get("phase") or "").lower() == "commentary"
            target_buf = comm_parts if is_comm else c_parts
            for part in (item.get("content") or []) if isinstance(item.get("content"), list) else []:
                if isinstance(part, dict) and part.get("type") in ("output_text", "text") and part.get("text"):
                    target_buf.append(str(part["text"]))
        elif itype == "reasoning":
            for s_part in (item.get("summary") or []) if isinstance(item.get("summary"), list) else []:
                if isinstance(s_part, dict) and s_part.get("text"):
                    r_parts.append(str(s_part["text"]))
        elif itype == "function_call":
            raw_args = item.get("arguments", "{}")
            args_str = raw_args if isinstance(raw_args, str) else json.dumps(raw_args or {}, ensure_ascii=False)
            t_calls.append({
                "id": str(item.get("call_id") or item.get("id") or f"call_{idx + 1}"),
                "type": "function",
                "function": {
                    "name": str(item.get("name") or ""),
                    "arguments": args_str,
                },
            })
    return (c_parts if c_parts else comm_parts), r_parts, t_calls


def _execute_responses_sse_attempt(
    *,
    base_url: str,
    api_key: str,
    resp_payload: Dict[str, Any],
    orig_messages: List[Dict[str, Any]],
    ttft_timeout_s: float,
    chunk_idle_timeout_s: float,
    strict_watchdog_override: bool = False,
    soft_total_deadline_s: Optional[float] = None,
    allow_partial_text_salvage: bool = False,
    extra_headers: Optional[Dict[str, str]] = None,
    is_anchor_prewarm: bool = False,
    on_first_token_cb: Optional[Callable[[int], None]] = None,
    conn_factory: Optional[Callable[[str, int, float, bool], Any]] = None,
) -> Tuple[int, Optional[Dict[str, Any]], Optional[SSEResult]]:
    """
    Executes one raw HTTP POST `/responses` over `http.client` with Two-Stage Semantic SSE Watchdog:
      - Raw `: keep-alive` proxy comment lines NEVER advance `ttft_timeout_s` or `chunk_idle_timeout_s` (AC 3);
      - Recognizes `response.reasoning_summary_text.delta`, `response.output_text.delta`,
        `response.function_call_arguments.delta`, `response.output_item.done`, and `response.completed`.
    """
    parsed = urllib.parse.urlparse(f"{base_url.rstrip('/')}/responses")
    host = parsed.hostname or "127.0.0.1"
    is_tls = parsed.scheme == "https"
    port = parsed.port or (443 if is_tls else 80)
    path = parsed.path or "/v1/responses"
    if parsed.query:
        path = f"{path}?{parsed.query}"

    t_start = time.monotonic()
    body_bytes = json.dumps(resp_payload, ensure_ascii=False).encode("utf-8")
    headers = {
        "Authorization": f"Bearer {api_key}",
        "Content-Type": "application/json",
        "Accept": "text/event-stream, application/json",
        "Connection": "close",
    }
    if extra_headers:
        headers.update(extra_headers)

    conn: Optional[Any] = None
    try:
        if conn_factory is not None:
            conn = conn_factory(host, port, min(ttft_timeout_s, 15.0), is_tls)
        elif is_tls:
            conn = http.client.HTTPSConnection(
                host, port, timeout=min(ttft_timeout_s, 15.0), context=ssl.create_default_context()
            )
        else:
            conn = http.client.HTTPConnection(host, port, timeout=min(ttft_timeout_s, 15.0))

        conn.connect()
        rem_connect = ttft_timeout_s - (time.monotonic() - t_start)
        if rem_connect <= 0:
            raise socket.timeout("ttft_timeout before request write")
        conn.timeout = rem_connect
        _set_active_socket_timeout(conn, None, rem_connect)

        conn.request("POST", path, body=body_bytes, headers=headers)
        resp = conn.getresponse()
        http_status = resp.status
        content_type = (resp.getheader("Content-Type") or "").lower()

        if not (200 <= http_status < 300):
            raw_err = resp.read(65_536).decode("utf-8", errors="replace")
            try:
                err_obj = json.loads(raw_err)
            except Exception:
                err_obj = {"raw_error": raw_err}
            return http_status, err_obj, None

        actual_model = str(resp_payload.get("model") or "")

        # Plain JSON fallback if upstream returned non-streaming `response` object
        if "text/event-stream" not in content_type and not resp_payload.get("stream", True):
            rem = ttft_timeout_s - (time.monotonic() - t_start)
            if rem <= 0:
                raise socket.timeout("ttft_timeout")
            _set_active_socket_timeout(conn, resp, max(0.1, rem))
            raw_body = resp.read().decode("utf-8", errors="replace")
            elapsed_ms = int(round((time.monotonic() - t_start) * 1000))
            data = json.loads(raw_body) if raw_body.strip() else {}
            if isinstance(data, dict) and data.get("error"):
                err_str = json.dumps(data["error"], ensure_ascii=False)
                fault = classify_http_or_stream_error(200, err_str, "stream_embedded_error")
                return 200, None, SSEResult(False, 200, actual_model, "", "", [], "", {}, False, None, elapsed_ms, fault)
            c_p, r_p, tcs = _extract_responses_output_items(data.get("output") if isinstance(data, dict) else [])
            txt = "".join(c_p)
            r_txt = "".join(r_p)
            u_obj = _normalize_responses_usage(data.get("usage") if isinstance(data, dict) else None)
            inc_reason = ((data.get("incomplete_details") or {}).get("reason") or "") if isinstance(data, dict) else ""
            fin = "length" if inc_reason == "max_output_tokens" else ("tool_calls" if tcs else "stop")
            fault = classify_200_completion(
                has_choices=isinstance(data, dict) and ("output" in data or data.get("object") == "response"),
                content=txt,
                reasoning_content=r_txt,
                tool_calls=tcs,
                finish_reason=fin,
                usage=u_obj,
                is_anchor_prewarm=is_anchor_prewarm,
            )
            est = u_obj is None
            final_u = u_obj if u_obj is not None else _estimate_usage(orig_messages, txt, r_txt, tcs)
            return 200, None, SSEResult(
                ok=(fault.bucket == "NONE"),
                http_status=200,
                model=str(data.get("model") or actual_model),
                content=txt,
                reasoning_content=r_txt,
                tool_calls=tcs,
                finish_reason=fin,
                usage=final_u,
                usage_estimated=est,
                ttft_ms=elapsed_ms,
                elapsed_ms=elapsed_ms,
                fault=fault,
            )

        last_semantic_mono: Optional[float] = None
        last_in_progress_mono: Optional[float] = None
        saw_in_progress = False
        ttft_ms: Optional[int] = None
        content_parts: List[str] = []
        done_text_fallback: List[str] = []
        commentary_parts: List[str] = []
        phase_by_idx: Dict[int, str] = {}
        phase_by_item_id: Dict[str, str] = {}
        reasoning_parts: List[str] = []
        done_reasoning_fallback: List[str] = []
        tc_accum: Dict[int, Dict[str, Any]] = {}
        finish_reason = ""
        incomplete_reason = ""
        usage_obj: Optional[Dict[str, Any]] = None
        completed_output_items: List[Any] = []
        saw_done = False
        saw_response_event = False
        non_sse_buffer: List[str] = []
        active_reasoning_lease_s = max(chunk_idle_timeout_s, 135.0)

        def _try_salvage_streamed_text(note_tag: str, tail_notice: str) -> Optional[SSEResult]:
            if not allow_partial_text_salvage or tc_accum:
                return None
            txt_so_far = "".join(content_parts or done_text_fallback).strip()
            if len(txt_so_far) < 80 and commentary_parts:
                comm_cand = "".join(commentary_parts).strip()
                if len(comm_cand) >= 120:
                    txt_so_far = comm_cand
            if len(txt_so_far) < 80:
                return None
            r_so_far = "".join(reasoning_parts or done_reasoning_fallback)
            el_ms = int(round((time.monotonic() - t_start) * 1000))
            u_final = usage_obj if usage_obj is not None else _estimate_usage(orig_messages, txt_so_far, r_so_far, [])
            return SSEResult(
                ok=True,
                http_status=200,
                model=actual_model,
                content=f"{txt_so_far}\n\n{tail_notice}",
                reasoning_content=r_so_far,
                tool_calls=[],
                finish_reason=note_tag,
                usage=u_final,
                usage_estimated=(usage_obj is None),
                ttft_ms=ttft_ms if ttft_ms is not None else el_ms,
                elapsed_ms=el_ms,
                fault=FaultClassification("NONE", 0.0, False, "ok_salvaged", note_tag),
                self_healed_notes=[note_tag],
            )

        while True:
            now_mono = time.monotonic()
            total_elapsed = now_mono - t_start
            if soft_total_deadline_s is not None and total_elapsed >= soft_total_deadline_s:
                salvaged = _try_salvage_streamed_text(
                    "soft_deadline_harvested",
                    f"> *(流式保护：已达单次工具安全时限 {int(soft_total_deadline_s)}s，已无损收割上述流式正文)*",
                )
                if salvaged is not None:
                    return 200, None, salvaged
                elapsed_ms = int(round(total_elapsed * 1000))
                proved_alive = (ttft_ms is not None) or saw_in_progress or bool(reasoning_parts) or bool(commentary_parts)
                fault = _build_soft_deadline_fault(
                    soft_total_deadline_s=soft_total_deadline_s,
                    proved_alive_cot=proved_alive,
                    endpoint_label="Responses SSE",
                )
                return 200, None, SSEResult(False, 200, actual_model, "", "".join(reasoning_parts), [], "", {}, False, ttft_ms, elapsed_ms, fault)

            if last_semantic_mono is None:
                if not strict_watchdog_override and saw_in_progress and last_in_progress_mono is not None:
                    rem = max(
                        ttft_timeout_s - total_elapsed,
                        active_reasoning_lease_s - (now_mono - last_in_progress_mono),
                    )
                else:
                    rem = ttft_timeout_s - total_elapsed
                if rem <= 0:
                    elapsed_ms = int(round(total_elapsed * 1000))
                    fault = FaultClassification(
                        bucket="CHANNEL_FAULT",
                        weight=1.0,
                        is_hard_channel_error=True,
                        reason_code="ttft_timeout",
                        detail=f"No semantic token received within TTFT watchdog ({ttft_timeout_s}s).",
                    )
                    return 200, None, SSEResult(False, 200, actual_model, "", "", [], "", {}, False, None, elapsed_ms, fault)
            else:
                if not strict_watchdog_override and last_in_progress_mono is not None:
                    last_act = max(last_semantic_mono, last_in_progress_mono)
                    eff_idle = active_reasoning_lease_s
                else:
                    last_act = last_semantic_mono
                    eff_idle = chunk_idle_timeout_s
                rem = eff_idle - (now_mono - last_act)
                if rem <= 0:
                    elapsed_ms = int(round(total_elapsed * 1000))
                    fault = FaultClassification(
                        bucket="CHANNEL_FAULT",
                        weight=1.0,
                        is_hard_channel_error=True,
                        reason_code="chunk_idle_timeout",
                        detail=f"Responses SSE stream stalled for >{eff_idle}s.",
                    )
                    return 200, None, SSEResult(False, 200, actual_model, "", "", [], "", {}, False, ttft_ms, elapsed_ms, fault)

            if soft_total_deadline_s is not None:
                rem = min(rem, max(0.05, soft_total_deadline_s - total_elapsed))

            _set_active_socket_timeout(conn, resp, max(0.05, rem))
            try:
                raw_line = resp.readline() if hasattr(resp, "readline") else resp.fp.readline()
            except (socket.timeout, TimeoutError):
                now_to = time.monotonic()
                el_to = now_to - t_start
                if soft_total_deadline_s is not None and el_to >= (soft_total_deadline_s - 0.05):
                    salvaged = _try_salvage_streamed_text(
                        "soft_deadline_harvested",
                        f"> *(流式保护：已达单次工具安全时限 {int(soft_total_deadline_s)}s，已无损收割上述流式正文)*",
                    )
                    if salvaged is not None:
                        return 200, None, salvaged
                    proved_alive = (ttft_ms is not None) or saw_in_progress or bool(reasoning_parts) or bool(commentary_parts)
                    fault = _build_soft_deadline_fault(
                        soft_total_deadline_s=soft_total_deadline_s,
                        proved_alive_cot=proved_alive,
                        endpoint_label="Responses SSE",
                    )
                    return 200, None, SSEResult(
                        False, 200, actual_model, "", "".join(reasoning_parts), [], "", {}, False, ttft_ms, int(round(el_to * 1000)), fault
                    )
                if last_semantic_mono is None:
                    fault = FaultClassification(
                        bucket="CHANNEL_FAULT",
                        weight=1.0,
                        is_hard_channel_error=True,
                        reason_code="ttft_timeout",
                        detail=f"No semantic token received within TTFT watchdog ({ttft_timeout_s}s).",
                    )
                    return 200, None, SSEResult(
                        False, 200, actual_model, "", "", [], "", {}, False, None, int(round(el_to * 1000)), fault
                    )
                fault = FaultClassification(
                    bucket="CHANNEL_FAULT",
                    weight=1.0,
                    is_hard_channel_error=True,
                    reason_code="chunk_idle_timeout",
                    detail=f"Responses SSE stream stalled for >{chunk_idle_timeout_s}s.",
                )
                return 200, None, SSEResult(
                    False, 200, actual_model, "", "", [], "", {}, False, ttft_ms, int(round(el_to * 1000)), fault
                )

            if not raw_line:
                break

            line = raw_line.decode("utf-8", errors="replace").strip()
            if not line or line.startswith(":") or line.startswith("event:") or line.startswith("id:"):
                # Anti-keepalive spoofing: NEVER advance watchdog on `: keep-alive` comments or bare `event:` lines!
                continue

            if not line.startswith("data:"):
                non_sse_buffer.append(line)
                continue

            data_str = line[5:].strip()
            if data_str == "[DONE]":
                saw_done = True
                break

            try:
                chunk = json.loads(data_str)
            except Exception as exc:
                salvaged = _try_salvage_streamed_text(
                    "mid_frame_cutoff_salvaged",
                    "> *(流式保护：上游中转网关在长连接时限处截断末尾帧，已无损保留上述已接收正文)*",
                )
                if salvaged is not None:
                    return 200, None, salvaged
                elapsed_s = time.monotonic() - t_start
                elapsed_ms = int(round(elapsed_s * 1000))
                proved_alive = (
                    (ttft_ms is not None)
                    or saw_in_progress
                    or bool(reasoning_parts)
                    or bool(commentary_parts)
                    or bool(content_parts)
                )
                if _is_upstream_stream_wall_timeout(str(exc), elapsed_s, proved_alive):
                    fault = _build_soft_deadline_fault(
                        soft_total_deadline_s=round(elapsed_s, 1),
                        proved_alive_cot=True,
                        endpoint_label="Responses SSE (upstream stream wall)",
                    )
                    return 200, None, SSEResult(
                        False, 200, actual_model, "", "".join(reasoning_parts), [], "", {}, False, ttft_ms, elapsed_ms, fault
                    )
                fault = FaultClassification(
                    bucket="CHANNEL_FAULT",
                    weight=1.0,
                    is_hard_channel_error=True,
                    reason_code="sse_corrupt_json_chunk",
                    detail=f"Malformed JSON in /responses SSE frame: {exc}",
                )
                return 200, None, SSEResult(False, 200, actual_model, "", "", [], "", {}, False, ttft_ms, elapsed_ms, fault)

            if not isinstance(chunk, dict):
                continue

            ev_type = str(chunk.get("type") or "")

            # Handle in-band error or `response.failed`
            if ev_type in ("error", "response.failed") or ("error" in chunk and chunk["error"]):
                salvaged = _try_salvage_streamed_text(
                    "upstream_stream_error_salvaged",
                    "> *(流式保护：上游中转网关在长连接尾段返回流中断，已无损保留上述已接收正文)*",
                )
                if salvaged is not None:
                    return 200, None, salvaged
                elapsed_s = time.monotonic() - t_start
                elapsed_ms = int(round(elapsed_s * 1000))
                err_obj = chunk.get("error") or ((chunk.get("response") or {}).get("error")) or chunk
                err_txt = json.dumps(err_obj, ensure_ascii=False)
                proved_alive = (
                    (ttft_ms is not None)
                    or saw_in_progress
                    or bool(reasoning_parts)
                    or bool(commentary_parts)
                    or bool(content_parts)
                )
                if _is_upstream_stream_wall_timeout(err_txt, elapsed_s, proved_alive):
                    fault = _build_soft_deadline_fault(
                        soft_total_deadline_s=round(elapsed_s, 1),
                        proved_alive_cot=True,
                        endpoint_label="Responses SSE (upstream stream wall)",
                    )
                    return 200, None, SSEResult(
                        False, 200, actual_model, "", "".join(reasoning_parts), [], "", {}, False, ttft_ms, elapsed_ms, fault
                    )
                fault = classify_http_or_stream_error(200, err_txt, "sse_inband_error")
                return 200, None, SSEResult(False, 200, actual_model, "", "", [], "", {}, False, ttft_ms, elapsed_ms, fault)

            resp_obj = chunk.get("response") if isinstance(chunk.get("response"), dict) else {}
            if resp_obj.get("model"):
                actual_model = str(resp_obj["model"])

            if ev_type in ("response.created", "response.in_progress"):
                saw_response_event = True
                saw_in_progress = True
                last_in_progress_mono = time.monotonic()
                continue

            if saw_in_progress and (
                (ev_type == "keepalive" and isinstance(chunk.get("sequence_number"), int))
                or ev_type.startswith(("response.output_item.", "response.reasoning_summary_part.", "response.content_part."))
            ):
                last_in_progress_mono = time.monotonic()

            has_semantic = False

            if ev_type == "response.output_text.delta":
                saw_response_event = True
                c_delta = str(chunk.get("delta") or "")
                if c_delta:
                    out_i = int(chunk.get("output_index") or -1)
                    it_id = str(chunk.get("item_id") or "")
                    ph = phase_by_item_id.get(it_id) or phase_by_idx.get(out_i) or ""
                    if ph == "commentary":
                        commentary_parts.append(c_delta)
                        reasoning_parts.append(c_delta)
                    else:
                        content_parts.append(c_delta)
                    has_semantic = True

            elif ev_type == "response.output_text.done":
                saw_response_event = True
                full_t = str(chunk.get("text") or "")
                if full_t:
                    out_i = int(chunk.get("output_index") or -1)
                    it_id = str(chunk.get("item_id") or "")
                    ph = phase_by_item_id.get(it_id) or phase_by_idx.get(out_i) or ""
                    if ph == "commentary":
                        if not commentary_parts:
                            commentary_parts.append(full_t)
                    else:
                        done_text_fallback.append(full_t)
                    has_semantic = True

            elif ev_type in ("response.reasoning_summary_text.delta", "response.reasoning_text.delta"):
                saw_response_event = True
                r_delta = str(chunk.get("delta") or "")
                if r_delta:
                    reasoning_parts.append(r_delta)
                    has_semantic = True

            elif ev_type in ("response.reasoning_summary_text.done", "response.reasoning_text.done"):
                saw_response_event = True
                full_r = str(chunk.get("text") or "")
                if full_r:
                    done_reasoning_fallback.append(full_r)
                    has_semantic = True

            elif ev_type == "response.output_item.added":
                saw_response_event = True
                item = chunk.get("item") if isinstance(chunk.get("item"), dict) else {}
                out_idx = int(chunk.get("output_index") or 0)
                ph_val = str(item.get("phase") or "").lower()
                if ph_val:
                    phase_by_idx[out_idx] = ph_val
                    if item.get("id"):
                        phase_by_item_id[str(item["id"])] = ph_val
                if item.get("type") == "function_call":
                    tc_accum[out_idx] = {
                        "id": str(item.get("call_id") or item.get("id") or ""),
                        "type": "function",
                        "function": {
                            "name": str(item.get("name") or ""),
                            "arguments": str(item.get("arguments") or ""),
                        },
                    }
                    has_semantic = True

            elif ev_type == "response.function_call_arguments.delta":
                saw_response_event = True
                out_idx = int(chunk.get("output_index") or 0)
                arg_delta = str(chunk.get("delta") or "")
                slot = tc_accum.setdefault(
                    out_idx,
                    {"id": "", "type": "function", "function": {"name": "", "arguments": ""}},
                )
                if arg_delta:
                    slot["function"]["arguments"] += arg_delta
                    has_semantic = True

            elif ev_type == "response.function_call_arguments.done":
                saw_response_event = True
                out_idx = int(chunk.get("output_index") or 0)
                if "arguments" in chunk and chunk["arguments"] is not None:
                    slot = tc_accum.setdefault(
                        out_idx,
                        {"id": "", "type": "function", "function": {"name": "", "arguments": ""}},
                    )
                    slot["function"]["arguments"] = str(chunk["arguments"])
                    has_semantic = True

            elif ev_type == "response.output_item.done":
                saw_response_event = True
                item = chunk.get("item") if isinstance(chunk.get("item"), dict) else {}
                if item.get("type") == "function_call":
                    out_idx = int(chunk.get("output_index") or 0)
                    raw_args = item.get("arguments", "")
                    args_str = raw_args if isinstance(raw_args, str) else json.dumps(raw_args or {}, ensure_ascii=False)
                    slot = tc_accum.setdefault(
                        out_idx,
                        {"id": "", "type": "function", "function": {"name": "", "arguments": ""}},
                    )
                    if item.get("call_id") or item.get("id"):
                        slot["id"] = str(item.get("call_id") or item.get("id"))
                    if item.get("name"):
                        slot["function"]["name"] = str(item["name"])
                    if args_str:
                        slot["function"]["arguments"] = args_str
                    has_semantic = True

            elif ev_type in ("response.completed", "response.incomplete", "response.done"):
                saw_response_event = True
                saw_done = True
                if isinstance(resp_obj.get("usage"), dict):
                    usage_obj = _normalize_responses_usage(resp_obj["usage"])
                if isinstance(resp_obj.get("output"), list):
                    completed_output_items = resp_obj["output"]
                if ev_type == "response.incomplete":
                    inc_r = str(((resp_obj.get("incomplete_details") or {}).get("reason")) or "")
                    incomplete_reason = inc_r
                    finish_reason = "length" if inc_r == "max_output_tokens" else "incomplete"
                else:
                    finish_reason = "tool_calls" if tc_accum else "stop"
                has_semantic = True

            if has_semantic:
                now_tok = time.monotonic()
                if last_semantic_mono is None:
                    ttft_ms = int(round((now_tok - t_start) * 1000))
                    if on_first_token_cb:
                        try:
                            on_first_token_cb(ttft_ms)
                        except Exception:
                            pass
                last_semantic_mono = now_tok

            if saw_done:
                break

        elapsed_ms = int(round((time.monotonic() - t_start) * 1000))

        # Handle non-SSE JSON returned despite stream=True
        if not saw_response_event and non_sse_buffer:
            try:
                plain = json.loads("\n".join(non_sse_buffer))
                if isinstance(plain, dict) and ("output" in plain or plain.get("object") == "response"):
                    c_p, r_p, tcs = _extract_responses_output_items(plain.get("output") or [])
                    txt = "".join(c_p)
                    r_txt = "".join(r_p)
                    u_obj = _normalize_responses_usage(plain.get("usage"))
                    fin = "tool_calls" if tcs else "stop"
                    fault = classify_200_completion(
                        has_choices=True,
                        content=txt,
                        reasoning_content=r_txt,
                        tool_calls=tcs,
                        finish_reason=fin,
                        usage=u_obj,
                        is_anchor_prewarm=is_anchor_prewarm,
                    )
                    est = u_obj is None
                    final_u = u_obj if u_obj is not None else _estimate_usage(orig_messages, txt, r_txt, tcs)
                    return 200, None, SSEResult(
                        ok=(fault.bucket == "NONE"),
                        http_status=200,
                        model=str(plain.get("model") or actual_model),
                        content=txt,
                        reasoning_content=r_txt,
                        tool_calls=tcs,
                        finish_reason=fin,
                        usage=final_u,
                        usage_estimated=est,
                        ttft_ms=elapsed_ms,
                        elapsed_ms=elapsed_ms,
                        fault=fault,
                    )
            except Exception:
                pass

        if not saw_done:
            salvaged = _try_salvage_streamed_text(
                "premature_eof_salvaged",
                "> *(流式保护：上游 /responses 流未发送 completed 提前关闭连接，已无损保留上述已接收正文)*",
            )
            if salvaged is not None:
                return 200, None, salvaged
            proved_alive = (
                (ttft_ms is not None)
                or saw_in_progress
                or bool(reasoning_parts)
                or bool(commentary_parts)
                or bool(content_parts)
            )
            if _is_upstream_stream_wall_timeout("premature_eof", elapsed_ms / 1000.0, proved_alive):
                fault = _build_soft_deadline_fault(
                    soft_total_deadline_s=round(elapsed_ms / 1000.0, 1),
                    proved_alive_cot=True,
                    endpoint_label="Responses SSE (upstream stream wall)",
                )
                return 200, None, SSEResult(
                    False, 200, actual_model, "", "".join(reasoning_parts), [], finish_reason, {}, False, ttft_ms, elapsed_ms, fault
                )
            fault = FaultClassification(
                bucket="CHANNEL_FAULT",
                weight=1.0,
                is_hard_channel_error=True,
                reason_code="sse_premature_eof",
                detail="Responses SSE stream terminated before receiving 'response.completed'.",
            )
            return 200, None, SSEResult(False, 200, actual_model, "", "", [], finish_reason, {}, False, ttft_ms, elapsed_ms, fault)

        fb_c, fb_r, fb_tcs = _extract_responses_output_items(completed_output_items)
        full_content = (
            "".join(content_parts)
            or "".join(done_text_fallback)
            or "".join(fb_c)
            or ("" if tc_accum or fb_tcs else "".join(commentary_parts))
        )
        full_reasoning = "".join(reasoning_parts) or "".join(done_reasoning_fallback) or "".join(fb_r)
        if tc_accum:
            assembled_tcs = [tc_accum[k] for k in sorted(tc_accum.keys())]
            for idx, tc in enumerate(assembled_tcs):
                if not tc.get("id"):
                    tc["id"] = f"call_{idx + 1}"
        else:
            assembled_tcs = fb_tcs
        if assembled_tcs and finish_reason == "stop":
            finish_reason = "tool_calls"

        fault = classify_200_completion(
            has_choices=saw_response_event or is_anchor_prewarm,
            content=full_content,
            reasoning_content=full_reasoning,
            tool_calls=assembled_tcs,
            finish_reason=finish_reason,
            usage=usage_obj,
            is_anchor_prewarm=is_anchor_prewarm,
        )
        if fault.bucket != "NONE" and finish_reason == "incomplete":
            proved_alive = (ttft_ms is not None) or saw_in_progress or bool(full_reasoning)
            if _is_upstream_stream_wall_timeout(incomplete_reason, elapsed_ms / 1000.0, proved_alive):
                fault = _build_soft_deadline_fault(
                    soft_total_deadline_s=round(elapsed_ms / 1000.0, 1),
                    proved_alive_cot=True,
                    endpoint_label="Responses SSE (incomplete stream wall)",
                )
        est = usage_obj is None
        final_usage = usage_obj if usage_obj is not None else _estimate_usage(
            orig_messages, full_content, full_reasoning, assembled_tcs
        )
        return 200, None, SSEResult(
            ok=(fault.bucket == "NONE"),
            http_status=200,
            model=actual_model,
            content=full_content,
            reasoning_content=full_reasoning,
            tool_calls=assembled_tcs,
            finish_reason=finish_reason,
            usage=final_usage,
            usage_estimated=est,
            ttft_ms=ttft_ms if ttft_ms is not None else elapsed_ms,
            elapsed_ms=elapsed_ms,
            fault=fault,
        )
    except socket.timeout:
        elapsed_ms = int(round((time.monotonic() - t_start) * 1000))
        fault = FaultClassification(
            bucket="CHANNEL_FAULT",
            weight=1.0,
            is_hard_channel_error=True,
            reason_code="ttft_timeout",
            detail=f"Socket timed out waiting for /responses within {ttft_timeout_s}s.",
        )
        return 0, None, SSEResult(False, 0, str(resp_payload.get("model")), "", "", [], "", {}, False, None, elapsed_ms, fault)
    except ConnectionRefusedError as exc:
        elapsed_ms = int(round((time.monotonic() - t_start) * 1000))
        fault = classify_http_or_stream_error(0, f"TCP connection refused ({host}:{port}): {exc}", "tcp_connect_refused")
        return 0, None, SSEResult(False, 0, str(resp_payload.get("model")), "", "", [], "", {}, False, None, elapsed_ms, fault)
    except OSError as exc:
        elapsed_ms = int(round((time.monotonic() - t_start) * 1000))
        code_hint = "tcp_connect_error" if "resp" not in locals() else "sse_socket_io_error"
        fault = classify_http_or_stream_error(0, f"{type(exc).__name__}: {exc}", code_hint)
        return 0, None, SSEResult(False, 0, str(resp_payload.get("model")), "", "", [], "", {}, False, None, elapsed_ms, fault)
    except Exception as exc:
        elapsed_ms = int(round((time.monotonic() - t_start) * 1000))
        fault = classify_http_or_stream_error(0, f"{type(exc).__name__}: {exc}", "client_stream_exception")
        return 0, None, SSEResult(False, 0, str(resp_payload.get("model")), "", "", [], "", {}, False, None, elapsed_ms, fault)
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass


def _compute_responses_live_ttft_budget(
    *,
    base_ttft_s: float,
    messages: List[Dict[str, Any]],
    is_ping: bool,
    strict_override: bool,
    has_mock_conn: bool,
    soft_total_deadline_s: Optional[float],
) -> float:
    """
    Computes the Phase-1 TTFT deadline for `/v1/responses`:
      - Preserves exact `base_ttft_s` whenever `strict_override` or `has_mock_conn` is True (AC 3),
        or on `is_ping=True` (`G0` quick health probe: `max(base_ttft_s, 75.0)`).
      - On live non-ping `/v1/responses` calls (`127.0.0.1:15721` CC Switch proxy defaults to
        `streaming_first_byte_timeout = 60s` with `max_retries = 3`), grants a 2-attempt handshake
        grace window (`125.0s` base, scaling up to `155.0s` for large `>8K`-token file attachments)
        so CC Switch's internal Retry #2 after a 60s upstream prefill stall is never prematurely
        severed at `75.0s`.
    """
    if strict_override or has_mock_conn:
        return base_ttft_s
    if is_ping:
        return max(base_ttft_s, 75.0)
    try:
        est_chars = sum(len(json.dumps(m, ensure_ascii=False)) for m in (messages or []))
    except Exception:
        est_chars = 0
    est_tokens = est_chars // 4
    extra_prefill_s = min(30.0, max(0.0, (est_tokens - 8_000) / 600.0)) if est_tokens > 8_000 else 0.0
    budget = max(base_ttft_s, 125.0 + extra_prefill_s)
    if soft_total_deadline_s is not None and soft_total_deadline_s > 30.0:
        budget = min(budget, max(base_ttft_s, soft_total_deadline_s - 25.0))
    return round(budget, 1)


def call_whitelist_sse(
    *,
    base_url: str,
    api_key: str,
    spec: WhitelistModelSpec,
    profile_store: ChannelProfileStore,
    messages: List[Dict[str, Any]],
    gear: str = "G2",
    is_ping: bool = False,
    is_prewarm: bool = False,
    wire_dialect: str = "OPENAI_RELAY",
    tools: Optional[List[Dict[str, Any]]] = None,
    tool_choice: Optional[Any] = None,
    requested_max_tokens: Optional[int] = None,
    raw_extra_params: Optional[Dict[str, Any]] = None,
    sticky_session_id: Optional[str] = None,
    ttft_override_s: Optional[float] = None,
    chunk_idle_override_s: Optional[float] = None,
    soft_total_deadline_s: Optional[float] = None,
    allow_partial_text_salvage: bool = False,
    prefer_responses_api: Optional[bool] = None,
    advisory_effort_override: Optional[str] = None,
    on_first_token_cb: Optional[Callable[[int], None]] = None,
    conn_factory: Optional[Callable[[str, int, float, bool], Any]] = None,
) -> Tuple[SSEResult, Dict[str, Any]]:
    """
    High-level SSE execution wrapper with native Codex `/v1/responses` support for GPT-6 models
    and zero-penalty dialect self-healing:
      1. GPT-6 (`gpt_sol`, `gpt_astra`) routes to Codex `/v1/responses` on live relays (with
         automatic 404/405/501 fallback to `/v1/chat/completions` if upstream lacks `/responses`);
      2. `stream_options` HTTP 400 -> strips `stream_options` & caches `strip_stream_options=True`;
      3. Astra `"ultra"` HTTP 400 -> sets `relay_rejects_ultra=True` & resends with `"max"`;
      4. Gateway `max_tokens` / `max_output_tokens` ceiling HTTP 400 -> clamps/strips & retries.
    """
    prof = profile_store.get(spec.canonical_id)
    payload, audit_meta = build_sanitized_chat_payload(
        spec=spec,
        profile=prof,
        messages=messages,
        gear=gear,
        is_ping=is_ping,
        is_anchor_prewarm=is_prewarm,
        wire_dialect=wire_dialect,
        tools=tools,
        tool_choice=tool_choice,
        requested_max_tokens=requested_max_tokens,
        raw_extra_params=raw_extra_params,
        sticky_user_tag=sticky_session_id,
        stream=True,
    )
    if advisory_effort_override and spec.family == "gpt_astra" and not is_ping:
        payload["reasoning_effort"] = advisory_effort_override
        audit_meta["effective_effort"] = advisory_effort_override

    extra_hdrs = {"X-Session-Id": sticky_session_id} if sticky_session_id else None
    ttft_s = ttft_override_s if ttft_override_s is not None else (
        spec.prewarm_ttft_timeout_s if is_prewarm else spec.ttft_timeout_s
    )
    idle_s = chunk_idle_override_s if chunk_idle_override_s is not None else spec.chunk_idle_timeout_s
    strict_override = (ttft_override_s is not None) or (chunk_idle_override_s is not None)

    use_responses = bool(
        spec.family in ("gpt_sol", "gpt_astra")
        and not prof.responses_api_unsupported
        and (
            prefer_responses_api is True
            or (
                prefer_responses_api is None
                and conn_factory is None
                and wire_dialect != "SELF_HOSTED_RAW"
            )
        )
    )
    include_resp_max_tok = True

    healed: List[str] = list(audit_meta.get("sanitized_notes") or [])

    for _attempt in range(5):
        if use_responses:
            resp_payload = build_sanitized_responses_payload(
                payload,
                spec=spec,
                is_ping=is_ping,
                explicit_max_tokens=requested_max_tokens,
                include_max_output_tokens=include_resp_max_tok,
            )
            resp_ttft_s = _compute_responses_live_ttft_budget(
                base_ttft_s=ttft_s,
                messages=messages,
                is_ping=is_ping,
                strict_override=strict_override,
                has_mock_conn=(conn_factory is not None),
                soft_total_deadline_s=soft_total_deadline_s,
            )
            audit_meta["wire_endpoint"] = "/v1/responses"
            audit_meta["effective_ttft_budget_s"] = resp_ttft_s
            status, err_dict, sse_res = _execute_responses_sse_attempt(
                base_url=base_url,
                api_key=api_key,
                resp_payload=resp_payload,
                orig_messages=messages,
                ttft_timeout_s=resp_ttft_s,
                chunk_idle_timeout_s=idle_s,
                strict_watchdog_override=strict_override,
                soft_total_deadline_s=soft_total_deadline_s,
                allow_partial_text_salvage=allow_partial_text_salvage,
                extra_headers=extra_hdrs,
                is_anchor_prewarm=is_prewarm,
                on_first_token_cb=on_first_token_cb,
                conn_factory=conn_factory,
            )
        else:
            audit_meta["wire_endpoint"] = "/v1/chat/completions"
            status, err_dict, sse_res = _execute_single_sse_attempt(
                base_url=base_url,
                api_key=api_key,
                payload=payload,
                ttft_timeout_s=ttft_s,
                chunk_idle_timeout_s=idle_s,
                soft_total_deadline_s=soft_total_deadline_s,
                allow_partial_text_salvage=allow_partial_text_salvage,
                extra_headers=extra_hdrs,
                is_anchor_prewarm=is_prewarm,
                on_first_token_cb=on_first_token_cb,
                conn_factory=conn_factory,
            )

        if sse_res is not None:
            if sse_res.fault.reason_code == "heavy_cot_deadline_exceeded":
                profile_store.update(spec.canonical_id, upstream_300s_wall_seen=True)
                # Same-channel Codex effort self-heal: if `"ultra"`/`"max"` hit the upstream 300s Go relay
                # stream wall on a live gateway, retry once at Codex-standard `"high"` on the SAME Astra model!
                if (
                    _attempt == 0
                    and conn_factory is None
                    and spec.family == "gpt_astra"
                    and payload.get("reasoning_effort") in ("ultra", "max")
                ):
                    payload["reasoning_effort"] = "high"
                    audit_meta["effective_effort"] = "high"
                    healed.append("healed_300s_wall_effort_max_to_high")
                    continue

            # One-shot jittered retry on transient upstream OpenAI/relay "currently overloaded" before first token
            if (
                not sse_res.ok
                and _attempt == 0
                and sse_res.ttft_ms is None
                and sse_res.fault.reason_code == "sse_inband_error"
                and "overloaded" in (sse_res.fault.detail or "").lower()
            ):
                if (
                    not use_responses
                    and spec.family == "gpt_sol"
                    and not prof.responses_api_unsupported
                    and conn_factory is None
                    and wire_dialect != "SELF_HOSTED_RAW"
                ):
                    use_responses = True
                    healed.append("healed_chat_overload_switch_to_responses")
                else:
                    time.sleep(1.5 + random.uniform(0.2, 1.3))
                    healed.append("retried_transient_upstream_overload")
                continue

            sse_res.self_healed_notes = healed
            # Update channel fingerprint telemetry on success or COT truncation
            if sse_res.ttft_ms is not None and sse_res.ok:
                profile_store.update(spec.canonical_id, last_ttft_ms=sse_res.ttft_ms)
            if sse_res.fault.cot_truncated:
                profile_store.update(spec.canonical_id, cot_truncated_seen=True)
                if is_ping:
                    profile_store.update(spec.canonical_id, cot_starved_on_ping=True)
            u = sse_res.usage or {}
            if "prompt_cache_hit_tokens" in u or "cached_tokens" in (u.get("prompt_tokens_details") or {}):
                profile_store.update(spec.canonical_id, reports_kv_cache=True)
            r_toks = int(((u.get("completion_tokens_details") or {}).get("reasoning_tokens")) or u.get("reasoning_tokens") or 0)
            if r_toks > 0 and not sse_res.reasoning_content:
                profile_store.update(spec.canonical_id, opaque_cot_stripped=True)
            return sse_res, audit_meta

        # Non-200 HTTP response: inspect for zero-penalty self-healing cases!
        err_str = json.dumps(err_dict, ensure_ascii=False) if isinstance(err_dict, dict) else str(err_dict)
        low_err = err_str.lower()

        # Case 0: Upstream relay does not implement `/v1/responses` (404 / 405 / 501) -> fall back to `/chat/completions`!
        if use_responses and status in (404, 405, 501):
            use_responses = False
            profile_store.update(spec.canonical_id, responses_api_unsupported=True)
            healed.append("healed_responses_404_fallback_chat_completions")
            continue

        is_upstream_400 = (
            status == 400
            or '"upstream_status": 400' in low_err
            or '"upstream_status":400' in low_err
        )

        if is_upstream_400 and not PAYLOAD_FATAL_RE.search(err_str):
            # Case A: `stream_options` unsupported on `/chat/completions`
            if not use_responses and "stream_options" in payload and ("stream_options" in low_err or "include_usage" in low_err):
                payload.pop("stream_options", None)
                profile_store.update(spec.canonical_id, strip_stream_options=True)
                healed.append("healed_strip_stream_options")
                continue

            # Case B: Astra `"ultra"` enum unsupported on official API / Codex relay -> fallback `"max"`!
            if (
                spec.family == "gpt_astra"
                and payload.get("reasoning_effort") == "ultra"
                and (
                    "ultra" in low_err
                    or "reasoning_effort" in low_err
                    or "reasoning.effort" in low_err
                    or "invalid value" in low_err
                    or "invalid_value" in low_err
                    or "supported values" in low_err
                )
            ):
                payload["reasoning_effort"] = "max"
                audit_meta["effective_effort"] = "max"
                profile_store.update(spec.canonical_id, relay_rejects_ultra=True)
                healed.append("healed_ultra_to_max_fallback")
                continue

            # Case B2: `/responses` `max_output_tokens` parameter rejected by Codex OAuth backend
            if use_responses and include_resp_max_tok and "max_output_tokens" in low_err:
                include_resp_max_tok = False
                healed.append("healed_strip_max_output_tokens")
                continue

            # Case C: Anchor prewarm `max_tokens=1` below relay floor (e.g. min 16)
            if not use_responses and is_prewarm and int(payload.get("max_tokens") or 0) < 16 and "max_tokens" in low_err:
                payload["max_tokens"] = 16
                healed.append("healed_prewarm_min_tokens_16")
                continue

            # Case D: Strict proxy lower `max_tokens` ceiling (e.g. 65536 or 32768)
            if not use_responses and ("max_tokens" in low_err or "max_completion_tokens" in low_err) and int(payload.get("max_tokens") or 0) > 16_384:
                cur_mt = int(payload["max_tokens"])
                next_cap = 65_536 if cur_mt > 65_536 else (32_768 if cur_mt > 32_768 else 16_384)
                payload["max_tokens"] = next_cap
                profile_store.update(spec.canonical_id, max_tokens_cap=next_cap)
                healed.append(f"healed_max_tokens_cap_{next_cap}")
                continue

        # Unrecoverable HTTP error -> classify into 3 buckets
        fault = classify_http_or_stream_error(status, err_str)
        fail_res = SSEResult(
            ok=False,
            http_status=status,
            model=str(payload.get("model") or spec.canonical_id),
            content="",
            reasoning_content="",
            tool_calls=[],
            finish_reason="",
            usage={},
            usage_estimated=False,
            ttft_ms=None,
            elapsed_ms=0,
            fault=fault,
            self_healed_notes=healed,
        )
        return fail_res, audit_meta

    fault = FaultClassification("CHANNEL_FAULT", 1.0, True, "max_self_heal_retries", "Exhausted self-heal retries.")
    return SSEResult(False, 400, spec.canonical_id, "", "", [], "", {}, False, None, 0, fault, healed), audit_meta
