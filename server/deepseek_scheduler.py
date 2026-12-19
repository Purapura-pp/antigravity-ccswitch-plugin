#!/usr/bin/env python3
"""
4-Layer KV Prefix-Cache Scheduler, WarmPoolRegistry (`4.08x` Multi-Ticket Amortization),
LSM Dirty-Baseline Compaction, Sticky Key-Pool Guard, and Multi-Model Unidirectional
Master-Worker ReAct Runner for `antigravity-ccswitch-plugin` (v1.5.0).

Implements:
1. Four-Layer Frozen Prompt Stack:
   - Layer 0: Pool-locked `reasoning_effort` + Canonical sorted `FROZEN_WORKER_TOOLS` JSON.
   - Layer 1: Static timestamp-free worker charter (`LAYER1_WORKER_CHARTER`).
   - Layer 2: 64-token aligned, 3-Tier Cold-to-Hot Stratified Frozen Corpus Snapshot
     (`TIER_0_MANUALS_HEADERS` -> `TIER_1_BASE_LIBS` -> `TIER_2_BUSINESS_SRC`), git-HEAD
     baseline isolation, LSM compaction equation (`N_rem >= L_base / D`), and `>= 295,936`-px
     ViT image floor audit.
   - Layer 3: Ephemeral ticket tail, `[WORKING_TREE_OVERRIDES]`, `[RESUME_CONTEXT]`, and
     `OPAQUE_COT_STRIPPED` `<= 40`-token `[STATE]` breadcrumb anti-amnesia contract.
2. `Anchor-Then-Burst` Cold-Prefix Pre-Warming Fence (`> 32K` tokens & `>= 2` tickets) +
   Sticky Session Routing (`user` + `X-Session-Id`) + `NON_STICKY_KEY_POOL` serial fallback
   when first 3 post-prewarm requests average `< 50%` `cache_hit_ratio`.
3. `WarmPoolRegistry` (`300s` TTL) & Multi-Ticket Amortized `4.0816x` Break-Even Law:
   `L_prefix > 4.0816 * M_queued * E[K] * delta_T_cot_step`.
4. ReAct Execution Engine wired to `sse_client.call_whitelist_sse` & `circuit_router.UnidirectionalRouter`:
   - Local `tool_allowlist` hard interception,
   - Dual-mode supervisor (`role="tool"` tail convergence at `max_react_steps - 2`; mid-turn
     `role="system"` GC strictly on phase transitions),
   - Real-time mid-ticket capability escalation with `reasoning_content` scrubbing & direct
     Astra `gpt-6.3-astra (Rank 55, "ultra")` handover,
   - Zero-retry `Rank 60` handover on `PAYLOAD_FATAL`,
   - `OFFPEAK_BATCH` UTC scheduling guard.
"""

import base64
import dataclasses
from dataclasses import dataclass
import datetime
import fnmatch
import hashlib
import json
import mimetypes
import os
import pathlib
import re
import struct
import subprocess
import tempfile
import threading
import time
from typing import Any, Callable, Dict, List, Literal, Optional, Sequence, Set, Tuple

from circuit_router import (
    TicketCapabilityScoreboard,
    UnidirectionalRouter,
    scrub_messages_for_hot_handover,
)
from sse_client import (
    ChannelProfileStore,
    SPEC_BY_CANONICAL,
    SSEResult,
    call_whitelist_sse,
    resolve_whitelist_model,
)

# ---------------------------------------------------------------------------
# Constants & Pricing / Architecture Thresholds (v1.5.0)
# ---------------------------------------------------------------------------

VIT_MIN_PIXELS = 295_936  # ~544x544 ViT feature floor
TOKEN_BLOCK_ALIGN_CHARS = 256  # ~64 tokens alignment block boundary
PREWARM_DEFAULT_MIN_TOKENS = 32_768  # PRD 4.2: >32K cold snapshot + >=2 concurrent tickets

# Peak pricing (USD per 1M tokens); off-peak is exact 50% across all 3 components,
# preserving the invariant break-even ratio: 1.20 / (0.30 - 0.006) = 4.08163265...
PEAK_CACHE_HIT_PER_1M = 0.006
PEAK_CACHE_MISS_PER_1M = 0.300
PEAK_OUTPUT_PER_1M = 1.200
CACHE_BREAK_MULTIPLIER = PEAK_OUTPUT_PER_1M / (PEAK_CACHE_MISS_PER_1M - PEAK_CACHE_HIT_PER_1M)

TIER0_MANUAL_HEADER_EXTS = {
    ".md",
    ".rst",
    ".txt",
    ".adoc",
    ".h",
    ".hpp",
    ".hh",
    ".hxx",
    ".d.ts",
    ".proto",
    ".graphql",
    ".sql",
}

TIER1_MANIFEST_EXTS = {
    ".toml",
    ".yaml",
    ".yml",
    ".json",
    ".lock",
    ".ini",
    ".cfg",
}

TIER0_DIR_PREFIXES = ("docs/", "doc/", "specs/", "spec/", "include/", "datasheets/", "manuals/")
TIER1_DIR_PREFIXES = ("common/", "core/", "lib/", "libs/", "utils/", "util/", "pkg/", "shared/", "base/")

COLD_DOC_AND_HEADER_EXTS = TIER0_MANUAL_HEADER_EXTS | TIER1_MANIFEST_EXTS

DEFAULT_TEXT_CODE_EXTS = COLD_DOC_AND_HEADER_EXTS | {
    ".py",
    ".js",
    ".jsx",
    ".ts",
    ".tsx",
    ".c",
    ".cc",
    ".cpp",
    ".rs",
    ".go",
    ".java",
    ".kt",
    ".cs",
    ".rb",
    ".php",
    ".swift",
    ".scala",
    ".sh",
    ".ps1",
    ".html",
    ".css",
    ".scss",
    ".vue",
    ".svelte",
}

# Layer 1 Static Worker Charter: strictly invariant (zero timestamps, UUIDs, or dynamic tool lists)
LAYER1_WORKER_CHARTER = (
    "You are a deterministic engineering sub-agent worker operating under a strict Master-Worker "
    "dispatch contract.\n"
    "Rules:\n"
    "1. Treat the system context and frozen corpus snapshot above as authoritative read-only ground truth; "
    "if `[WORKING_TREE_OVERRIDES]` are present in the user ticket, those overrides supersede the "
    "corresponding baseline files in the frozen snapshot.\n"
    "2. Invoke only tools permitted by the ticket's `[TOOL_ALLOWLIST]` constraint. Keep tool arguments "
    "minimal, deterministic, and strictly inside the workspace.\n"
    "3. Cite exact relative file paths and 1-based line ranges (`path/to/file:L10-L25`) for every claim.\n"
    "4. When generating a code fix, submit the unified diff via `propose_patch` if permitted, and conclude "
    "with a concise, high-density engineering summary without conversational filler."
)

ANTI_AMNESIA_STATE_CONTRACT = (
    "[ANTI_AMNESIA_STATE_CONTRACT]: Upstream relay strips hidden `reasoning_content` across turns. "
    "Whenever you emit `tool_calls`, you MUST simultaneously output a single-line `<= 40`-token "
    "`[STATE] <verified facts -> next check>` progress breadcrumb inside `content` so multi-step "
    "state is never lost."
)

STATE_BREADCRUMB_RE = re.compile(r"\[STATE\]\s*\S+", re.IGNORECASE)


# ---------------------------------------------------------------------------
# Layer 0 Canonical Frozen Tool Table (Never mutated per ticket!)
# ---------------------------------------------------------------------------

def _canonicalize_obj(obj: Any) -> Any:
    """Recursively sort dict keys so JSON serialization is bit-for-bit deterministic."""
    if isinstance(obj, dict):
        return {k: _canonicalize_obj(obj[k]) for k in sorted(obj.keys())}
    if isinstance(obj, list):
        return [_canonicalize_obj(x) for x in obj]
    return obj


def canonical_json(obj: Any) -> str:
    return json.dumps(_canonicalize_obj(obj), ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def sha256_short(text: str, length: int = 16) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()[:length]


_RAW_WORKER_TOOLS: List[Dict[str, Any]] = [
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
                    "file_pattern": {
                        "type": "string",
                        "description": "Optional glob filter for filenames (e.g. '*.py', '*.c').",
                    },
                    "path": {
                        "type": "string",
                        "description": "Optional relative subdirectory to narrow the search (default '.').",
                    },
                    "query": {
                        "type": "string",
                        "description": "Substring or regular expression to search for.",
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
                    "end_line": {
                        "type": "integer",
                        "description": "1-based inclusive end line (default 200; max 300 lines per call).",
                    },
                    "path": {
                        "type": "string",
                        "description": "Relative path of the file inside the workspace.",
                    },
                    "start_line": {
                        "type": "integer",
                        "description": "1-based start line (default 1).",
                    },
                },
                "required": ["path"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "git_diff_status",
            "description": "Inspect read-only git working-tree status or unified diff for a relative path.",
            "parameters": {
                "type": "object",
                "properties": {
                    "mode": {
                        "type": "string",
                        "enum": ["status", "diff"],
                        "description": "Inspect short status or working-tree unified diff.",
                    },
                    "path": {
                        "type": "string",
                        "description": "Optional relative file/directory path filter.",
                    },
                },
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "propose_patch",
            "description": (
                "Submit a candidate unified diff patch artifact without directly overwriting workspace "
                "files. Returns patch artifact path and line validation summary."
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "summary": {
                        "type": "string",
                        "description": "One-line summary of the root cause and fix.",
                    },
                    "target_file": {
                        "type": "string",
                        "description": "Primary relative file path modified by this patch.",
                    },
                    "unified_diff": {
                        "type": "string",
                        "description": "Standard unified diff (`--- a/...`, `+++ b/...`, `@@ ... @@`).",
                    },
                },
                "required": ["target_file", "unified_diff"],
            },
        },
    },
]

FROZEN_WORKER_TOOLS: List[Dict[str, Any]] = _canonicalize_obj(_RAW_WORKER_TOOLS)
FROZEN_WORKER_TOOLS_JSON: str = canonical_json(FROZEN_WORKER_TOOLS)
FROZEN_TOOLS_HASH: str = f"sha256:{sha256_short(FROZEN_WORKER_TOOLS_JSON, 24)}"
ALL_FROZEN_TOOL_NAMES: Tuple[str, ...] = tuple(
    t["function"]["name"] for t in FROZEN_WORKER_TOOLS
)


# ---------------------------------------------------------------------------
# UTC Billing Window & KV Cost / Savings Telemetry Helpers
# ---------------------------------------------------------------------------

def inspect_billing_window(utc_now: Optional[datetime.datetime] = None) -> Dict[str, Any]:
    """
    Official peak hours (UTC):
      Monday-Friday 01:00-04:00 UTC (09:00-12:00 BJT) and 06:00-10:00 UTC (14:00-18:00 BJT).
    All other weekday hours and weekends enjoy 50% off-peak pricing.
    """
    now = utc_now or datetime.datetime.now(datetime.timezone.utc)
    weekday = now.weekday()  # 0 = Mon .. 6 = Sun
    decimal_hour = now.hour + (now.minute / 60.0) + (now.second / 3600.0)

    is_peak = False
    minutes_until_offpeak = 0
    if weekday < 5:
        if 1.0 <= decimal_hour < 4.0:
            is_peak = True
            minutes_until_offpeak = max(1, int(round((4.0 - decimal_hour) * 60)))
        elif 6.0 <= decimal_hour < 10.0:
            is_peak = True
            minutes_until_offpeak = max(1, int(round((10.0 - decimal_hour) * 60)))

    discount_factor = 1.0 if is_peak else 0.5
    return {
        "window": "PEAK_100PCT" if is_peak else "OFFPEAK_50PCT",
        "is_offpeak": not is_peak,
        "discount_factor": discount_factor,
        "utc_iso": now.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "minutes_until_offpeak": minutes_until_offpeak,
    }


def extract_kv_telemetry(
    usage: Optional[Dict[str, Any]],
    utc_now: Optional[datetime.datetime] = None,
    gateway_stripped_reasoning: bool = False,
    expected_shared_cache: bool = False,
) -> Dict[str, Any]:
    billing = inspect_billing_window(utc_now)
    u = usage or {}
    prompt_tokens = int(u.get("prompt_tokens") or 0)
    completion_tokens = int(u.get("completion_tokens") or 0)
    total_tokens = int(u.get("total_tokens") or (prompt_tokens + completion_tokens))

    p_details = u.get("prompt_tokens_details") if isinstance(u.get("prompt_tokens_details"), dict) else {}
    c_details = u.get("completion_tokens_details") if isinstance(u.get("completion_tokens_details"), dict) else {}

    if "prompt_cache_hit_tokens" in u or "prompt_cache_miss_tokens" in u:
        hit_tokens = int(u.get("prompt_cache_hit_tokens") or 0)
        miss_tokens = int(u.get("prompt_cache_miss_tokens") or max(0, prompt_tokens - hit_tokens))
        cache_reported = True
    elif "cached_tokens" in p_details:
        hit_tokens = int(p_details.get("cached_tokens") or 0)
        miss_tokens = max(0, prompt_tokens - hit_tokens)
        cache_reported = True
    else:
        hit_tokens = 0
        miss_tokens = prompt_tokens
        cache_reported = False

    reasoning_tokens = int(c_details.get("reasoning_tokens") or u.get("reasoning_tokens") or 0)
    denom = hit_tokens + miss_tokens
    hit_ratio = round(hit_tokens / denom, 4) if denom > 0 else 0.0
    cot_load_ratio = round(min(1.0, reasoning_tokens / float(completion_tokens)), 4) if completion_tokens > 0 else 0.0

    factor = billing["discount_factor"]
    est_cost = (
        (hit_tokens / 1_000_000.0) * (PEAK_CACHE_HIT_PER_1M * factor)
        + (miss_tokens / 1_000_000.0) * (PEAK_CACHE_MISS_PER_1M * factor)
        + (completion_tokens / 1_000_000.0) * (PEAK_OUTPUT_PER_1M * factor)
    )
    saved_usd = (hit_tokens / 1_000_000.0) * ((PEAK_CACHE_MISS_PER_1M - PEAK_CACHE_HIT_PER_1M) * factor)

    if not cache_reported or denom == 0:
        health_grade = "UNREPORTED"
    elif hit_ratio >= 0.90:
        health_grade = "OPTIMAL_90PLUS"
    elif hit_ratio >= 0.50:
        health_grade = "WARM"
    else:
        health_grade = "DEGRADED_BELOW_50" if expected_shared_cache else "COLD_MISS"

    return {
        "cache_reported": cache_reported,
        "prompt_tokens": prompt_tokens,
        "prompt_cache_hit_tokens": hit_tokens,
        "prompt_cache_miss_tokens": miss_tokens,
        "cache_hit_ratio": hit_ratio,
        "cache_health_grade": health_grade,
        "total_output_tokens": completion_tokens,
        "reasoning_tokens": reasoning_tokens,
        "cot_load_ratio": cot_load_ratio,
        "total_tokens": total_tokens,
        "estimated_cost_usd": round(est_cost, 6),
        "saved_usd": round(saved_usd, 6),
        "billing_window": billing["window"],
        "is_offpeak": billing["is_offpeak"],
        "gateway_stripped_reasoning": gateway_stripped_reasoning,
    }


# ---------------------------------------------------------------------------
# WarmPoolRegistry (`300s` TTL) & Quantized G0-G3 Gearbox (PRD Section 4.3)
# ---------------------------------------------------------------------------

GearCode = Literal["G0", "G1", "G2", "G3"]
WireDialect = Literal["openai_compat", "vllm_native"]


class WarmPoolRegistry:
    """
    Tracks warm `(corpus_snapshot_id, gear)` KV prefix pools locally with a 300s sliding TTL.
    - If a target gear is already warm on `snapshot_id`, gear-switch cache penalty = 0.
    - If `G2` is warm while `G1` is cold, `route_reasoning_gear` applies the multi-ticket
      amortized `4.08x` lock equation to defend the 50x KV prefix cache discount.
    """

    def __init__(self, ttl_seconds: float = 300.0, clock_fn: Callable[[], float] = time.monotonic) -> None:
        self._ttl = float(ttl_seconds)
        self._clock = clock_fn
        self._lock = threading.Lock()
        self._entries: Dict[Tuple[str, str], float] = {}

    def mark_warm(self, snapshot_id: str, gear: str) -> None:
        if not snapshot_id or not gear:
            return
        with self._lock:
            self._entries[(snapshot_id, gear.upper())] = self._clock()

    def is_warm(self, snapshot_id: str, gear: str) -> bool:
        if not snapshot_id or not gear:
            return False
        now = self._clock()
        key = (snapshot_id, gear.upper())
        with self._lock:
            ts = self._entries.get(key)
            if ts is None:
                return False
            if (now - ts) > self._ttl:
                self._entries.pop(key, None)
                return False
            return True

    def clear(self) -> None:
        with self._lock:
            self._entries.clear()

    def snapshot_active(self) -> List[Dict[str, Any]]:
        now = self._clock()
        out: List[Dict[str, Any]] = []
        with self._lock:
            for (sid, g), ts in list(self._entries.items()):
                rem = self._ttl - (now - ts)
                if rem <= 0:
                    self._entries.pop((sid, g), None)
                else:
                    out.append({"corpus_snapshot_id": sid, "gear": g, "ttl_remaining_s": round(rem, 1)})
        return out


@dataclass
class TaskProfile:
    prefix_tokens: int = 0
    requires_reasoning: bool = True
    complexity: Literal["trivial", "standard", "hard"] = "standard"
    retry_count: int = 0
    expected_react_steps: int = 1
    queued_similar_tickets: int = 1
    per_step_cot_saving_tokens: int = 2500
    corpus_snapshot_id: str = ""


@dataclass
class GearDecision:
    gear: GearCode
    pool_tag: str
    thinking: bool
    effort_int: Optional[int]
    effort_str: str
    temperature: float
    top_p: float
    recommended_max_tokens: int
    cache_break_threshold_tokens: int
    lifecycle_cot_saving_tokens: int
    reason: str


GEAR_PRESETS: Dict[GearCode, Dict[str, Any]] = {
    "G0": {
        "pool_tag": "G0_CHAT",
        "thinking": False,
        "effort_int": None,
        "effort_str": "none",
        "temperature": 1.0,
        "top_p": 1.0,
        "max_tokens": 8_192,
    },
    "G1": {
        "pool_tag": "G1_SHORT_FAST",
        "thinking": True,
        "effort_int": 25,
        "effort_str": "low",
        "temperature": 1.0,
        "top_p": 0.95,
        "max_tokens": 32_768,
    },
    "G2": {
        "pool_tag": "G2_STANDARD",
        "thinking": True,
        "effort_int": 75,
        "effort_str": "high",
        "temperature": 1.0,
        "top_p": 0.95,
        "max_tokens": 65_536,
    },
    "G3": {
        "pool_tag": "G3_MAX",
        "thinking": True,
        "effort_int": 100,
        "effort_str": "max",
        "temperature": 1.0,
        "top_p": 0.95,
        "max_tokens": 128_000,
    },
}


def route_reasoning_gear(
    task: TaskProfile,
    explicit_gear: Optional[str] = None,
    warm_registry: Optional[WarmPoolRegistry] = None,
) -> GearDecision:
    """
    Quantized 4-Gear Router incorporating `WarmPoolRegistry` and the multi-ticket amortized
    `4.0816x` break-even equation (PRD Section 4.3):
      L_prefix > 4.0816 * M_queued * E[K] * delta_T_cot_per_step
    """
    m_queued = max(1, int(task.queued_similar_tickets or 1))
    steps = max(1, int(task.expected_react_steps or 1))
    per_step_save = max(0, int(task.per_step_cot_saving_tokens or 0))
    amortized_saving = m_queued * steps * per_step_save
    threshold = int(round(CACHE_BREAK_MULTIPLIER * amortized_saving))

    norm_explicit = (explicit_gear or "").strip().upper()
    if norm_explicit and norm_explicit != "AUTO" and norm_explicit in GEAR_PRESETS:
        g_code: GearCode = norm_explicit  # type: ignore[assignment]
        p = GEAR_PRESETS[g_code]
        pool_tag = (
            "G2_SHARED_LOCKED"
            if (g_code == "G2" and (task.prefix_tokens > threshold or task.prefix_tokens >= 16_384))
            else p["pool_tag"]
        )
        return GearDecision(
            gear=g_code,
            pool_tag=pool_tag,
            thinking=p["thinking"],
            effort_int=p["effort_int"],
            effort_str=p["effort_str"],
            temperature=p["temperature"],
            top_p=p["top_p"],
            recommended_max_tokens=p["max_tokens"],
            cache_break_threshold_tokens=threshold,
            lifecycle_cot_saving_tokens=amortized_saving,
            reason=f"Explicit gear lock ({g_code})",
        )

    # 1. Pure extraction / transcription without reasoning -> G0
    if not task.requires_reasoning and task.retry_count == 0:
        p = GEAR_PRESETS["G0"]
        return GearDecision(
            gear="G0",
            pool_tag=p["pool_tag"],
            thinking=False,
            effort_int=None,
            effort_str="none",
            temperature=p["temperature"],
            top_p=p["top_p"],
            recommended_max_tokens=p["max_tokens"],
            cache_break_threshold_tokens=threshold,
            lifecycle_cot_saving_tokens=amortized_saving,
            reason="Non-reasoning extraction/format task -> G0 direct mode",
        )

    # 2. Retry escalation or hard root-cause task -> G3
    if task.retry_count >= 1 or task.complexity == "hard":
        p = GEAR_PRESETS["G3"]
        return GearDecision(
            gear="G3",
            pool_tag=p["pool_tag"],
            thinking=True,
            effort_int=100,
            effort_str="max",
            temperature=p["temperature"],
            top_p=p["top_p"],
            recommended_max_tokens=p["max_tokens"],
            cache_break_threshold_tokens=threshold,
            lifecycle_cot_saving_tokens=amortized_saving,
            reason=(
                f"Escalated due to retry_count={task.retry_count}"
                if task.retry_count >= 1
                else "Hard complexity root-cause task -> G3 max effort"
            ),
        )

    # 3. Trivial task candidate: check WarmPoolRegistry zero-penalty vs 4.08x G2 lock!
    if task.complexity == "trivial":
        g1_warm = bool(
            warm_registry and task.corpus_snapshot_id and warm_registry.is_warm(task.corpus_snapshot_id, "G1")
        )
        if g1_warm:
            p = GEAR_PRESETS["G1"]
            return GearDecision(
                gear="G1",
                pool_tag=p["pool_tag"],
                thinking=True,
                effort_int=25,
                effort_str="low",
                temperature=p["temperature"],
                top_p=p["top_p"],
                recommended_max_tokens=p["max_tokens"],
                cache_break_threshold_tokens=threshold,
                lifecycle_cot_saving_tokens=amortized_saving,
                reason="Target G1 pool already warm in WarmPoolRegistry (0 switch penalty) -> G1 low effort",
            )

        if task.prefix_tokens > threshold or task.prefix_tokens >= 16_384:
            p = GEAR_PRESETS["G2"]
            return GearDecision(
                gear="G2",
                pool_tag="G2_SHARED_LOCKED",
                thinking=True,
                effort_int=75,
                effort_str="high",
                temperature=p["temperature"],
                top_p=p["top_p"],
                recommended_max_tokens=p["max_tokens"],
                cache_break_threshold_tokens=threshold,
                lifecycle_cot_saving_tokens=amortized_saving,
                reason=(
                    f"4.08x cache defense: prefix_tokens ({task.prefix_tokens}) > "
                    f"threshold ({threshold} = 4.08x * M={m_queued} * K={steps} * {per_step_save}) -> locked to G2"
                ),
            )

        p = GEAR_PRESETS["G1"]
        return GearDecision(
            gear="G1",
            pool_tag=p["pool_tag"],
            thinking=True,
            effort_int=25,
            effort_str="low",
            temperature=p["temperature"],
            top_p=p["top_p"],
            recommended_max_tokens=p["max_tokens"],
            cache_break_threshold_tokens=threshold,
            lifecycle_cot_saving_tokens=amortized_saving,
            reason=f"Short cold prefix ({task.prefix_tokens} <= {threshold}, <16K) trivial task -> G1 low effort",
        )

    # 4. Standard engineering workload (locked to G2 on >=16K or >threshold)
    p = GEAR_PRESETS["G2"]
    locked = task.prefix_tokens >= 16_384 or task.prefix_tokens > threshold
    return GearDecision(
        gear="G2",
        pool_tag="G2_SHARED_LOCKED" if locked else "G2_STANDARD",
        thinking=True,
        effort_int=75,
        effort_str="high",
        temperature=p["temperature"],
        top_p=p["top_p"],
        recommended_max_tokens=p["max_tokens"],
        cache_break_threshold_tokens=threshold,
        lifecycle_cot_saving_tokens=amortized_saving,
        reason="Shared large corpus locked to G2 high effort" if locked else "Standard workload -> G2 high effort",
    )


def apply_gear_to_payload(
    payload: Dict[str, Any],
    decision: GearDecision,
    model_id: str,
    wire_dialect: str = "openai_compat",
    explicit_max_tokens: Optional[int] = None,
) -> Dict[str, Any]:
    """Legacy-compatible payload helper (prefer `sse_client.build_sanitized_chat_payload` for v1.5.0 calls)."""
    out = dict(payload)
    low_m = (model_id or "").lower()
    is_deepseek = "deepseek" in low_m
    is_astra = "astra" in low_m
    is_sol = "sol" in low_m
    target_max = int(explicit_max_tokens or (128_000 if is_astra else decision.recommended_max_tokens))
    out["max_tokens"] = target_max

    if is_deepseek:
        out["temperature"] = decision.temperature
        out["top_p"] = decision.top_p
        if wire_dialect in ("vllm_native", "SELF_HOSTED_RAW"):
            if decision.thinking and decision.effort_int is not None:
                out["reasoning_effort"] = decision.effort_int
                out["chat_template_kwargs"] = {"thinking": True, "reasoning_effort": decision.effort_int}
            else:
                out["chat_template_kwargs"] = {"thinking": False}
        else:
            out["thinking"] = {"type": "enabled" if decision.thinking else "disabled"}
            if decision.thinking:
                out["reasoning_effort"] = decision.effort_str
    elif is_astra:
        for k in ("temperature", "top_p", "thinking"):
            out.pop(k, None)
        out["reasoning_effort"] = "ultra"
    elif is_sol:
        for k in ("temperature", "top_p", "thinking"):
            out.pop(k, None)
        sol_map = {"G0": "low", "G1": "medium", "G2": "high", "G3": "high"}
        out["reasoning_effort"] = sol_map.get(decision.gear, "high")
    return out


def post_chat_with_wire_fallback(
    http_json_fn: Callable[[str, str, Optional[Dict[str, Any]], float], Tuple[int, Any]],
    base_url: str,
    payload: Dict[str, Any],
    timeout: float = 180.0,
) -> Tuple[int, Any, List[str]]:
    """Backward-compatible JSON fallback helper retained for non-SSE callers."""
    adaptations: List[str] = []
    cur = dict(payload)
    url = f"{base_url}/chat/completions"
    status, data = http_json_fn("POST", url, cur, timeout)
    if 200 <= status < 300 or status != 400:
        return status, data, adaptations
    err_text = json.dumps(data, ensure_ascii=False).lower() if isinstance(data, dict) else str(data).lower()
    if cur.get("reasoning_effort") == "ultra" and ("ultra" in err_text or "reasoning_effort" in err_text):
        cur["reasoning_effort"] = "max"
        adaptations.append("healed_ultra_to_max_fallback")
        status, data = http_json_fn("POST", url, cur, timeout)
    return status, data, adaptations


# ---------------------------------------------------------------------------
# Pure-Stdlib Image Dimension Inspector (ViT 295,936-Pixel Floor Guard)
# ---------------------------------------------------------------------------

def inspect_image_dimensions(path: str) -> Tuple[Optional[int], Optional[int]]:
    """Reads PNG, JPEG, or GIF pixel dimensions using pure Python stdlib `struct`."""
    try:
        with open(path, "rb") as f:
            head = f.read(32)
            if len(head) >= 24 and head.startswith(b"\x89PNG\r\n\x1a\n"):
                w, h = struct.unpack(">II", head[16:24])
                return int(w), int(h)
            if len(head) >= 10 and head[:6] in (b"GIF87a", b"GIF89a"):
                w, h = struct.unpack("<HH", head[6:10])
                return int(w), int(h)
            if len(head) >= 2 and head[:2] == b"\xff\xd8":
                f.seek(2)
                while True:
                    b = f.read(1)
                    if not b:
                        break
                    if b != b"\xff":
                        continue
                    while b == b"\xff":
                        b = f.read(1)
                    if not b:
                        break
                    marker = b[0]
                    if marker in (0xD8, 0xD9) or (0xD0 <= marker <= 0xD7):
                        continue
                    len_bytes = f.read(2)
                    if len(len_bytes) < 2:
                        break
                    seg_len = struct.unpack(">H", len_bytes)[0]
                    if marker in (0xC0, 0xC1, 0xC2, 0xC3, 0xC5, 0xC6, 0xC7, 0xC9, 0xCA, 0xCB, 0xCD, 0xCE, 0xCF):
                        sof = f.read(5)
                        if len(sof) == 5:
                            h, w = struct.unpack(">HH", sof[1:5])
                            return int(w), int(h)
                        break
                    f.seek(max(0, seg_len - 2), os.SEEK_CUR)
    except OSError:
        return None, None
    return None, None


# ---------------------------------------------------------------------------
# LSM Dirty-Baseline Compaction Equation & 3-Tier Layer-2 Corpus Manager
# ---------------------------------------------------------------------------

def should_compact_baseline(
    base_tokens: int,
    dirty_tokens: int,
    remaining_tickets: int,
) -> Dict[str, Any]:
    """
    PRD Section 4.1 LSM-Tree Incremental Coding Compaction Law:
    Refresh/merge Layer-2 baseline ONLY when `N_rem >= L_base / D`.
    """
    l_base = max(1, int(base_tokens or 1))
    d_tok = max(0, int(dirty_tokens or 0))
    n_rem = max(0, int(remaining_tickets or 0))
    if d_tok <= 0:
        return {
            "should_compact": False,
            "base_tokens": l_base,
            "dirty_tokens": 0,
            "remaining_tickets": n_rem,
            "threshold_tickets": None,
            "reason": "Zero dirty override tokens; Layer-2 baseline remains optimal.",
        }
    threshold = l_base / float(d_tok)
    compact = float(n_rem) >= threshold
    return {
        "should_compact": compact,
        "base_tokens": l_base,
        "dirty_tokens": d_tok,
        "remaining_tickets": n_rem,
        "threshold_tickets": round(threshold, 3),
        "reason": (
            f"N_rem ({n_rem}) >= L_base/D ({threshold:.2f}) -> trigger Layer-2 baseline compaction"
            if compact
            else f"N_rem ({n_rem}) < L_base/D ({threshold:.2f}) -> keep dirty files in Layer-3 overrides"
        ),
    }


class CorpusSnapshotManager:
    """
    Maintains Layer-2 Frozen Corpus Snapshots (v1.5.0) with:
    1. 3-Tier Cold-to-Hot stratification:
       `TIER_0_MANUALS_HEADERS` -> `TIER_1_BASE_LIBS` -> `TIER_2_BUSINESS_SRC` (lexicographical inside each tier).
    2. Git-HEAD baseline isolation + LSM compaction check (`should_compact_baseline`).
    3. 64-token chunk boundary alignment & ViT `>= 295,936`-pixel multimodal guard.
    4. Two-Phase `Anchor-Then-Burst` over SSE + sticky `user` / `X-Session-Id` routing +
       3-sample `< 50%` `NON_STICKY_KEY_POOL` detector (auto-disables prewarm & serializes bursts).
    """

    def __init__(
        self,
        ignored_dirs: Sequence[str],
        is_sensitive_fn: Callable[[str], bool],
        warm_registry: Optional[WarmPoolRegistry] = None,
    ) -> None:
        self._ignored_dirs = set(ignored_dirs)
        self._is_sensitive = is_sensitive_fn
        self.warm_registry = warm_registry or WarmPoolRegistry()
        self._lock = threading.Lock()
        self._snapshots: Dict[str, Dict[str, Any]] = {}
        self._pool_locks: Dict[str, threading.Lock] = {}

    def _detect_git_dirty_files(self, workspace_root: str) -> Tuple[set, set]:
        tracked_dirty: set = set()
        untracked: set = set()
        if not os.path.isdir(os.path.join(workspace_root, ".git")):
            return tracked_dirty, untracked
        try:
            out = subprocess.check_output(
                ["git", "status", "--porcelain"],
                cwd=workspace_root,
                stderr=subprocess.DEVNULL,
                text=True,
                encoding="utf-8",
                errors="replace",
                timeout=5,
            )
            for raw_line in out.splitlines():
                if len(raw_line) < 4:
                    continue
                status_xy = raw_line[:2]
                rel = raw_line[3:].strip().strip('"')
                if " -> " in rel:
                    rel = rel.split(" -> ", 1)[1].strip().strip('"')
                norm_rel = rel.replace("\\", "/")
                if status_xy == "??":
                    untracked.add(norm_rel)
                else:
                    tracked_dirty.add(norm_rel)
        except Exception:
            pass
        return tracked_dirty, untracked

    def _read_git_head_version(self, workspace_root: str, posix_rel: str) -> Optional[str]:
        try:
            return subprocess.check_output(
                ["git", "show", f"HEAD:{posix_rel}"],
                cwd=workspace_root,
                stderr=subprocess.DEVNULL,
                text=True,
                encoding="utf-8",
                errors="replace",
                timeout=4,
            )
        except Exception:
            return None

    def _classify_tier(self, posix_rel: str) -> int:
        """
        PRD Section 4.1 3-Tier Cold-to-Hot Stratification:
          0 -> Manuals / Datasheets / Public Headers
          1 -> Stable Base / Core Libraries & Manifests
          2 -> Business / Application Source Code
        """
        low = posix_rel.lower().lstrip("./")
        ext = os.path.splitext(low)[1]
        base = os.path.basename(low)
        if (
            ext in TIER0_MANUAL_HEADER_EXTS
            or base.startswith(("readme", "license", "architecture", "spec", "datasheet"))
            or low.startswith(TIER0_DIR_PREFIXES)
        ):
            return 0
        if (
            ext in TIER1_MANIFEST_EXTS
            or low.startswith(TIER1_DIR_PREFIXES)
            or any(f"/{seg}" in low for seg in TIER1_DIR_PREFIXES)
        ):
            return 1
        return 2

    def build_snapshot(
        self,
        workspace_dir: str,
        snapshot_label: str = "",
        include_paths: Optional[List[str]] = None,
        file_globs: Optional[List[str]] = None,
        dirty_files: Optional[List[str]] = None,
        image_paths: Optional[List[str]] = None,
        auto_extract_git_dirty: bool = True,
        max_total_chars: int = 1_600_000,
        max_single_file_chars: int = 160_000,
    ) -> Dict[str, Any]:
        root_real = os.path.realpath(workspace_dir)
        if not os.path.isdir(root_real):
            raise ValueError(f"workspace_dir is not a valid directory: {workspace_dir}")

        explicit_dirty = {p.replace("\\", "/").lstrip("./") for p in (dirty_files or [])}
        git_tracked_dirty, git_untracked = (
            self._detect_git_dirty_files(root_real) if auto_extract_git_dirty else (set(), set())
        )
        all_dirty = explicit_dirty | git_tracked_dirty | git_untracked

        candidate_files: List[Tuple[str, str]] = []
        if include_paths:
            for p in include_paths:
                abs_p = os.path.realpath(os.path.join(root_real, p) if not os.path.isabs(p) else p)
                if os.path.isdir(abs_p):
                    for cur_root, dirs, files in os.walk(abs_p):
                        dirs[:] = sorted(d for d in dirs if d not in self._ignored_dirs)
                        for fn in sorted(files):
                            if self._is_sensitive(fn):
                                continue
                            fp = os.path.join(cur_root, fn)
                            rel = os.path.relpath(fp, root_real).replace("\\", "/")
                            candidate_files.append((rel, fp))
                elif os.path.isfile(abs_p) and not self._is_sensitive(os.path.basename(abs_p)):
                    try:
                        rel = os.path.relpath(abs_p, root_real).replace("\\", "/")
                    except ValueError:
                        rel = os.path.basename(abs_p)
                    candidate_files.append((rel, abs_p))
        else:
            globs = file_globs or []
            for cur_root, dirs, files in os.walk(root_real):
                dirs[:] = sorted(d for d in dirs if d not in self._ignored_dirs)
                for fn in sorted(files):
                    if self._is_sensitive(fn):
                        continue
                    ext = os.path.splitext(fn.lower())[1]
                    if globs:
                        if not any(fnmatch.fnmatch(fn, g) for g in globs):
                            continue
                    elif ext not in DEFAULT_TEXT_CODE_EXTS:
                        continue
                    fp = os.path.join(cur_root, fn)
                    rel = os.path.relpath(fp, root_real).replace("\\", "/")
                    candidate_files.append((rel, fp))

        dedup: Dict[str, str] = {rel: fp for rel, fp in candidate_files}
        stratified = sorted(dedup.items(), key=lambda item: (self._classify_tier(item[0]), item[0]))

        tier_files: Dict[int, List[str]] = {0: [], 1: [], 2: []}
        tier_labels = {0: "TIER_0_MANUALS_HEADERS", 1: "TIER_1_BASE_LIBS", 2: "TIER_2_BUSINESS_SRC"}
        dirty_override_map: Dict[str, str] = {}
        frozen_blocks: List[str] = [
            "<FROZEN_CORPUS_SNAPSHOT>",
            "# Stratified Layer-2 Frozen Corpus (Tier 0 Manuals/Headers -> Tier 1 Base Libs -> Tier 2 Business Src)",
        ]
        used_chars = sum(len(x) for x in frozen_blocks)

        for rel, fp in stratified:
            try:
                if os.path.getsize(fp) > 1_500_000:
                    continue
                with open(fp, "r", encoding="utf-8", errors="replace") as f:
                    live_text = f.read(max_single_file_chars)
            except OSError:
                continue

            tier = self._classify_tier(rel)
            if rel in all_dirty:
                dirty_override_map[rel] = live_text
                head_baseline = self._read_git_head_version(root_real, rel) if rel not in git_untracked else None
                if head_baseline is None:
                    continue
                frozen_content = head_baseline[:max_single_file_chars]
            else:
                frozen_content = live_text

            entry_block = f"\n## [{tier_labels[tier]}] {rel}\n```\n{frozen_content}\n```"
            if used_chars + len(entry_block) > max_total_chars:
                break
            frozen_blocks.append(entry_block)
            used_chars += len(entry_block)
            tier_files[tier].append(rel)

        frozen_blocks.append("\n</FROZEN_CORPUS_SNAPSHOT>")
        raw_layer2 = "\n".join(frozen_blocks)

        # 64-token chunk boundary alignment (~256 UTF-8 chars)
        rem = len(raw_layer2) % TOKEN_BLOCK_ALIGN_CHARS
        if rem != 0:
            pad_needed = TOKEN_BLOCK_ALIGN_CHARS - rem
            if pad_needed >= 8:
                raw_layer2 = raw_layer2 + "\n<!--" + ("=" * (pad_needed - 8)) + "-->"
            else:
                raw_layer2 = raw_layer2 + (" " * pad_needed)

        # Native multimodal image audit & locked deterministic order (`min_pixels = 295,936`)
        image_audit: List[Dict[str, Any]] = []
        frozen_image_parts: List[Dict[str, Any]] = []
        for idx, img_path in enumerate(sorted(image_paths or [])):
            abs_img = os.path.realpath(
                os.path.join(root_real, img_path) if not os.path.isabs(img_path) else img_path
            )
            if not os.path.isfile(abs_img):
                image_audit.append({"order": idx, "path": img_path, "ok": False, "error": "file_not_found"})
                continue
            w, h = inspect_image_dimensions(abs_img)
            pixels = (w * h) if (w and h) else None
            meets_floor = bool(pixels is not None and pixels >= VIT_MIN_PIXELS)
            mime = mimetypes.guess_type(abs_img)[0] or "image/png"
            with open(abs_img, "rb") as img_f:
                b64 = base64.b64encode(img_f.read()).decode("ascii")
            frozen_image_parts.append({
                "type": "image_url",
                "image_url": {"url": f"data:{mime};base64,{b64}"},
            })
            audit_item: Dict[str, Any] = {
                "order": idx,
                "path": os.path.relpath(abs_img, root_real).replace("\\", "/")
                if os.path.commonpath([root_real, abs_img]) == root_real
                else abs_img,
                "width": w,
                "height": h,
                "pixels": pixels,
                "min_pixels_required": VIT_MIN_PIXELS,
                "meets_vit_floor": meets_floor,
            }
            if pixels is not None and not meets_floor:
                audit_item["warning"] = (
                    f"Image area ({w}x{h} = {pixels} px) is below ViT floor "
                    f"({VIT_MIN_PIXELS} px, ~544x544); upscale to avoid feature degradation."
                )
            image_audit.append(audit_item)

        layer2_hash = sha256_short(
            raw_layer2 + "|" + canonical_json([p["image_url"]["url"][:128] for p in frozen_image_parts]),
            16,
        )
        ws_slug = re.sub(r"[^a-zA-Z0-9_-]+", "_", os.path.basename(root_real)).strip("_")[:20] or "repo"
        label_slug = re.sub(r"[^a-zA-Z0-9_-]+", "_", snapshot_label).strip("_")[:16]
        prefix_slug = f"{ws_slug}_{label_slug}" if label_slug else ws_slug
        snapshot_id = f"{prefix_slug}_{layer2_hash[:10]}"

        est_tokens = max(1, (len(LAYER1_WORKER_CHARTER) + len(raw_layer2)) // 4 + len(frozen_image_parts) * 1024)
        dirty_toks = sum(len(v) for v in dirty_override_map.values()) // 4

        record: Dict[str, Any] = {
            "corpus_snapshot_id": snapshot_id,
            "workspace_dir": root_real,
            "created_at": time.time(),
            "frozen_layer2_hash": f"sha256:{layer2_hash}",
            "frozen_tools_hash": FROZEN_TOOLS_HASH,
            "estimated_prefix_tokens": est_tokens,
            "estimated_dirty_override_tokens": dirty_toks,
            "frozen_char_length": len(raw_layer2),
            "tier0_cold_count": len(tier_files[0]),
            "tier1_base_lib_count": len(tier_files[1]),
            "tier2_business_count": len(tier_files[2]),
            "tier1_warm_count": len(tier_files[1]) + len(tier_files[2]),
            "tier0_cold_files": tier_files[0],
            "tier1_base_lib_files": tier_files[1],
            "tier2_business_files": tier_files[2],
            "tier1_warm_files": tier_files[1] + tier_files[2],
            "dirty_override_files": sorted(dirty_override_map.keys()),
            "image_count": len(frozen_image_parts),
            "image_audit": image_audit,
            "_raw_layer2_text": raw_layer2,
            "_frozen_image_parts": frozen_image_parts,
            "_dirty_override_map": dirty_override_map,
            "_scoped_mode": bool(include_paths or file_globs),
            "_included_relpaths": sorted(dedup.keys()),
            "_include_paths": include_paths,
            "_file_globs": file_globs,
            "prewarmed_gears": {},
            "pool_telemetry_history": [],
            "non_sticky_key_pool": False,
            "relay_pool_jitter_warning": False,
            "recommended_max_workers": 8,
        }

        with self._lock:
            existing = self._snapshots.get(snapshot_id)
            if existing:
                record["prewarmed_gears"] = existing.get("prewarmed_gears", {})
                record["pool_telemetry_history"] = existing.get("pool_telemetry_history", [])
                record["non_sticky_key_pool"] = existing.get("non_sticky_key_pool", False)
                record["relay_pool_jitter_warning"] = existing.get("relay_pool_jitter_warning", False)
                record["recommended_max_workers"] = existing.get("recommended_max_workers", 8)
            self._snapshots[snapshot_id] = record
            self._pool_locks.setdefault(snapshot_id, threading.Lock())

        return self.public_view(record)

    def evaluate_compaction(
        self,
        snapshot_id: str,
        remaining_tickets: int,
        extra_dirty: Optional[List[str]] = None,
        in_memory_overrides: Optional[Dict[str, str]] = None,
        auto_compact: bool = False,
    ) -> Dict[str, Any]:
        """Evaluates `N_rem >= L_base / D` and optionally refreshes the Layer-2 baseline."""
        rec = self.get_internal(snapshot_id)
        if not rec:
            raise KeyError(f"Unknown corpus_snapshot_id: {snapshot_id}")
        overrides = self.refresh_live_dirty_overrides(rec, extra_dirty=extra_dirty)
        if in_memory_overrides:
            overrides.update(in_memory_overrides)
        dirty_tokens = sum(len(v) for v in overrides.values()) // 4
        verdict = should_compact_baseline(rec["estimated_prefix_tokens"], dirty_tokens, remaining_tickets)
        if verdict["should_compact"] and auto_compact:
            rebuilt = self.build_snapshot(
                workspace_dir=rec["workspace_dir"],
                snapshot_label="compacted",
                include_paths=rec.get("_include_paths"),
                file_globs=rec.get("_file_globs"),
                auto_extract_git_dirty=False,
            )
            verdict["compacted_snapshot_id"] = rebuilt["corpus_snapshot_id"]
        return verdict

    def get_internal(self, snapshot_id: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            return self._snapshots.get(snapshot_id)

    def delete_snapshot(self, snapshot_id: str) -> bool:
        with self._lock:
            self._pool_locks.pop(snapshot_id, None)
            return self._snapshots.pop(snapshot_id, None) is not None

    def clear_all(self) -> int:
        with self._lock:
            n = len(self._snapshots)
            self._snapshots.clear()
            self._pool_locks.clear()
            self.warm_registry.clear()
            return n

    def list_public(self) -> List[Dict[str, Any]]:
        with self._lock:
            items = sorted(self._snapshots.values(), key=lambda x: float(x.get("created_at") or 0), reverse=True)
            return [self.public_view(r) for r in items]

    @staticmethod
    def public_view(record: Dict[str, Any]) -> Dict[str, Any]:
        return {k: v for k, v in record.items() if not k.startswith("_")}

    def refresh_live_dirty_overrides(
        self,
        record: Dict[str, Any],
        extra_dirty: Optional[List[str]] = None,
    ) -> Dict[str, str]:
        root_real = record["workspace_dir"]
        tracked_dirty, untracked = self._detect_git_dirty_files(root_real)
        git_dirty = tracked_dirty | untracked
        if record.get("_scoped_mode"):
            allowed_scope = set(record.get("_included_relpaths") or [])
            git_dirty = {r for r in git_dirty if r in allowed_scope}
        combined = set(record.get("dirty_override_files") or []) | git_dirty | {
            p.replace("\\", "/").lstrip("./") for p in (extra_dirty or [])
        }
        overrides: Dict[str, str] = {}
        for rel in sorted(combined):
            fp = os.path.realpath(os.path.join(root_real, rel))
            try:
                if os.path.commonpath([root_real, fp]) != root_real:
                    continue
                if not os.path.isfile(fp) or self._is_sensitive(os.path.basename(fp)):
                    continue
                if os.path.getsize(fp) > 500_000:
                    continue
                with open(fp, "r", encoding="utf-8", errors="replace") as f:
                    overrides[rel] = f.read(80_000)
            except (OSError, ValueError):
                continue
        return overrides

    def build_layered_messages(
        self,
        record: Optional[Dict[str, Any]],
        layer3_ticket_text: str,
        include_dirty_overrides: bool = True,
        extra_dirty_files: Optional[List[str]] = None,
        explicit_working_tree_overrides: Optional[Dict[str, str]] = None,
    ) -> List[Dict[str, Any]]:
        """
        Constructs the strict 4-Layer aligned `messages` list:
          messages[0] (system): Layer 1 Static Charter (+ Layer 2 3-Tier Stratified Frozen Text)
          messages[1] (user)  : (Layer 2 Frozen Images in locked order +) Layer 3 Dynamic Tail & `[WORKING_TREE_OVERRIDES]`
        """
        if not record:
            tail_blocks: List[str] = []
            if explicit_working_tree_overrides:
                ov_lines = ["[WORKING_TREE_OVERRIDES]"]
                for rel in sorted(explicit_working_tree_overrides.keys()):
                    ov_lines.append(f"\n### Override: {rel}\n```\n{explicit_working_tree_overrides[rel]}\n```")
                tail_blocks.append("\n".join(ov_lines))
            tail_blocks.append(layer3_ticket_text)
            return [
                {"role": "system", "content": LAYER1_WORKER_CHARTER},
                {"role": "user", "content": "\n\n".join(tail_blocks)},
            ]

        frozen_sys = LAYER1_WORKER_CHARTER + "\n\n" + record["_raw_layer2_text"]
        tail_parts: List[str] = []

        merged_overrides: Dict[str, str] = {}
        if include_dirty_overrides:
            merged_overrides.update(self.refresh_live_dirty_overrides(record, extra_dirty=extra_dirty_files))
        if explicit_working_tree_overrides:
            for k, v in explicit_working_tree_overrides.items():
                merged_overrides[k.replace("\\", "/").lstrip("./")] = str(v)

        if merged_overrides:
            ov_lines = ["[WORKING_TREE_OVERRIDES (Supersedes baseline files in FROZEN_CORPUS_SNAPSHOT)]"]
            for rel in sorted(merged_overrides.keys()):
                ov_lines.append(f"\n### Override: {rel}\n```\n{merged_overrides[rel]}\n```")
            tail_parts.append("\n".join(ov_lines))

        tail_parts.append(layer3_ticket_text)
        full_tail = "\n\n".join(tail_parts)

        frozen_imgs = record.get("_frozen_image_parts") or []
        if frozen_imgs:
            user_content: Any = list(frozen_imgs) + [{"type": "text", "text": full_tail}]
        else:
            user_content = full_tail

        return [
            {"role": "system", "content": frozen_sys},
            {"role": "user", "content": user_content},
        ]

    def record_pool_hit_telemetry(
        self,
        snapshot_id: str,
        gear: str,
        kv_tel: Dict[str, Any],
        profile_store: Optional[ChannelProfileStore] = None,
        canonical_model: str = "deepseek-v4-flash",
    ) -> bool:
        """
        PRD Section 4.2 Sticky Key-Pool Detector:
        Evaluates the first 3 post-prewarm requests on `(snapshot_id, gear)`. If their mean
        `cache_hit_ratio < 0.50`, flags `NON_STICKY_KEY_POOL`, disables future Anchor prewarms,
        and downgrades burst concurrency to serial (`recommended_max_workers = 1`).
        """
        if not kv_tel.get("cache_reported"):
            return False
        g_up = (gear or "G2").upper()
        with self._lock:
            rec = self._snapshots.get(snapshot_id)
            if not rec:
                return False
            prewarmed_map = rec.get("prewarmed_gears") or {}
            is_prewarmed = any(k.split(":")[1] == g_up for k in prewarmed_map.keys() if ":" in k) or (g_up in prewarmed_map)
            ratio = float(kv_tel.get("cache_hit_ratio") or 0.0)
            if ratio >= 0.50:
                self.warm_registry.mark_warm(snapshot_id, g_up)

            hist: List[Dict[str, Any]] = rec.setdefault("pool_telemetry_history", [])
            hist.append({
                "ts": time.time(),
                "gear": g_up,
                "post_prewarm": is_prewarmed,
                "cache_hit_ratio": ratio,
                "hit_tokens": kv_tel.get("prompt_cache_hit_tokens", 0),
                "miss_tokens": kv_tel.get("prompt_cache_miss_tokens", 0),
            })
            if len(hist) > 40:
                del hist[:-40]

            post_pw_ratios = [h["cache_hit_ratio"] for h in hist if h.get("gear") == g_up and h.get("post_prewarm")]
            non_sticky = False
            if len(post_pw_ratios) >= 3:
                first_three_mean = sum(post_pw_ratios[:3]) / 3.0
                if first_three_mean < 0.50:
                    non_sticky = True
            elif len(hist) >= 3:
                same_g = [h["cache_hit_ratio"] for h in hist if h.get("gear") == g_up]
                if len(same_g) >= 3 and max(same_g[:-1]) >= 0.75 and ratio < 0.50:
                    non_sticky = True

            if non_sticky:
                rec["non_sticky_key_pool"] = True
                rec["relay_pool_jitter_warning"] = True
                rec["recommended_max_workers"] = 1
                if profile_store is not None and canonical_model in SPEC_BY_CANONICAL:
                    profile_store.update(canonical_model, non_sticky_key_pool=True)
            return bool(rec.get("non_sticky_key_pool"))

    def ensure_anchor_prewarmed(
        self,
        snapshot_id: str,
        model: str,
        decision: GearDecision,
        wire_dialect: str,
        base_url: str,
        api_key: str = "PROXY_MANAGED",
        profile_store: Optional[ChannelProfileStore] = None,
        http_json_fn: Optional[Callable[[str, str, Optional[Dict[str, Any]], float], Tuple[int, Any]]] = None,
        conn_factory: Optional[Callable[[str, int, float, bool], Any]] = None,
        include_frozen_tools: bool = True,
        force: bool = False,
        settle_delay_s: float = 0.25,
    ) -> Dict[str, Any]:
        """
        Two-Phase `Anchor-Then-Burst` Cold-Prefix Fence over SSE (`max_tokens=1`):
        - Injects sticky `"user": f"ccswitch_{snapshot_id}_{gear}"` & `X-Session-Id` header.
        - Automatically skipped if `NON_STICKY_KEY_POOL` was tripped on this snapshot/channel.
        """
        rec = self.get_internal(snapshot_id)
        if not rec:
            raise KeyError(f"Unknown corpus_snapshot_id: {snapshot_id}")

        spec = resolve_whitelist_model(model)
        p_store = profile_store or ChannelProfileStore()
        chan_prof = p_store.get(spec.canonical_id)

        if (rec.get("non_sticky_key_pool") or chan_prof.non_sticky_key_pool) and not force:
            return {
                "already_prewarmed": False,
                "skipped_non_sticky_pool": True,
                "ok": False,
                "reason": "NON_STICKY_KEY_POOL detected (<50% post-prewarm KV hit); Anchor disabled & burst serialized.",
            }

        pool_key = f"{spec.canonical_id}:{decision.gear}:{'tools' if include_frozen_tools else 'notools'}"
        with self._lock:
            p_lock = self._pool_locks.setdefault(snapshot_id, threading.Lock())

        with p_lock:
            existing = (rec.get("prewarmed_gears") or {}).get(pool_key)
            if existing and not force:
                self.warm_registry.mark_warm(snapshot_id, decision.gear)
                return {"already_prewarmed": True, "pool_key": pool_key, **existing}

            anchor_msgs = self.build_layered_messages(
                rec,
                layer3_ticket_text="Reply READY.",
                include_dirty_overrides=False,
            )
            sticky_id = f"ccswitch_{snapshot_id}_{decision.gear}"

            sse_res, audit_meta = call_whitelist_sse(
                base_url=base_url,
                api_key=api_key,
                spec=spec,
                profile_store=p_store,
                messages=anchor_msgs,
                gear=decision.gear,
                is_ping=False,
                is_prewarm=True,
                wire_dialect="SELF_HOSTED_RAW" if wire_dialect == "vllm_native" else "OPENAI_RELAY",
                tools=FROZEN_WORKER_TOOLS if include_frozen_tools else None,
                tool_choice="none" if include_frozen_tools else None,
                requested_max_tokens=1,
                sticky_session_id=sticky_id,
                conn_factory=conn_factory,
            )

            kv_tel = extract_kv_telemetry(sse_res.usage, expected_shared_cache=False)
            if sse_res.ok and kv_tel["prompt_cache_miss_tokens"] > 1024 and settle_delay_s > 0:
                time.sleep(settle_delay_s)

            anchor_info = {
                "ok": sse_res.ok,
                "status": sse_res.http_status,
                "model": spec.canonical_id,
                "gear": decision.gear,
                "sticky_session_id": sticky_id,
                "ttft_ms": sse_res.ttft_ms,
                "elapsed_seconds": round(sse_res.elapsed_ms / 1000.0, 3),
                "anchored_at": time.time(),
                "telemetry": kv_tel,
                "wire_adaptations": sse_res.self_healed_notes,
                "effective_effort": audit_meta.get("effective_effort"),
            }
            if sse_res.ok:
                self.warm_registry.mark_warm(snapshot_id, decision.gear)
                with self._lock:
                    rec.setdefault("prewarmed_gears", {})[pool_key] = anchor_info
            return {"already_prewarmed": False, "pool_key": pool_key, **anchor_info}


# ---------------------------------------------------------------------------
# Master-Worker Sub-Agent Execution Engine (v1.5.0)
# ---------------------------------------------------------------------------

EVIDENCE_ANCHOR_RE = re.compile(
    r"(?:`|\b)([A-Za-z0-9_./\\-]+\.[A-Za-z0-9_]+)(?::L?(\d+)(?:-L?(\d+))?)(?:`|\b)"
)


def _extract_evidence_anchors(text: str, tool_anchors: List[str]) -> List[str]:
    found: List[str] = list(tool_anchors)
    for m in EVIDENCE_ANCHOR_RE.finditer(text or ""):
        path_part = m.group(1).replace("\\", "/")
        l1, l2 = m.group(2), m.group(3)
        anchor = f"{path_part}:L{l1}-L{l2}" if l2 else f"{path_part}:L{l1}"
        if anchor not in found:
            found.append(anchor)
    return found[:24]


def execute_frozen_worker_tool(
    workspace_root: str,
    fn_name: str,
    fn_args: Dict[str, Any],
    base_exec_explorer_fn: Callable[[str, str, Dict[str, Any]], Tuple[str, str, Optional[str]]],
    task_id: str,
    patch_output_dir: Optional[str] = None,
) -> Tuple[str, str, Optional[str], Optional[str], Optional[str], bool]:
    """
    Executes one of the 5 `FROZEN_WORKER_TOOLS` inside the workspace sandbox.
    Returns: `(tool_output, step_label, file_uri, evidence_anchor, saved_patch_path, is_schema_hallucination)`
    """
    if fn_name in ("list_directory", "search_code", "read_file"):
        if fn_name == "read_file" and not str(fn_args.get("path") or "").strip():
            return "Error: Missing required parameter 'path'.", "参数幻觉: read_file 缺少 path", None, None, None, True
        if fn_name == "search_code" and not str(fn_args.get("query") or "").strip():
            return "Error: Missing required parameter 'query'.", "参数幻觉: search_code 缺少 query", None, None, None, True
        out, label, uri = base_exec_explorer_fn(workspace_root, fn_name, fn_args)
        anchor = None
        if fn_name == "read_file" and not out.startswith(("Error:", "Access denied:")):
            rel = str(fn_args.get("path") or "").replace("\\", "/")
            s_line = max(1, int(fn_args.get("start_line") or 1))
            e_line = max(s_line, int(fn_args.get("end_line") or (s_line + 199)))
            anchor = f"{rel}:L{s_line}-L{e_line}"
        return out, label, uri, anchor, None, False

    if fn_name == "git_diff_status":
        mode = str(fn_args.get("mode") or "status")
        rel = str(fn_args.get("path") or ".").strip()
        root_real = os.path.realpath(workspace_root)
        target = os.path.realpath(os.path.join(root_real, rel))
        if os.path.commonpath([root_real, target]) != root_real:
            return "Error: path outside workspace root.", f"拦截越界 git 查询: {rel}", None, None, None, False
        cmd = ["git", "status", "--short", "--", rel] if mode == "status" else ["git", "diff", "--", rel]
        try:
            git_out = subprocess.check_output(
                cmd,
                cwd=root_real,
                stderr=subprocess.STDOUT,
                text=True,
                encoding="utf-8",
                errors="replace",
                timeout=8,
            ).strip()
            return (git_out[:24_000] if git_out else "(clean / no output)"), f"Git {mode}: {rel}", None, None, None, False
        except Exception as exc:
            return f"Error running git {mode}: {exc}", f"Git {mode} 失败", None, None, None, False

    if fn_name == "propose_patch":
        target_file = str(fn_args.get("target_file") or "").replace("\\", "/").strip()
        diff_text = str(fn_args.get("unified_diff") or "").strip()
        summary = str(fn_args.get("summary") or "").strip()
        if not target_file or not diff_text:
            return "Error: Both 'target_file' and 'unified_diff' are required.", "补丁参数缺失", None, None, None, True
        out_dir = patch_output_dir or os.path.join(tempfile.gettempdir(), "antigravity_ccswitch_patches")
        os.makedirs(out_dir, exist_ok=True)
        patch_path = os.path.join(out_dir, f"{task_id}.patch")
        header_comment = f"# Summary: {summary}\n# Target: {target_file}\n" if summary else ""
        with open(patch_path, "w", encoding="utf-8") as f:
            f.write(header_comment + diff_text + "\n")
        has_hunks = "@@" in diff_text
        if not has_hunks:
            return (
                "Error: unified_diff missing valid '@@ ... @@' hunk header.",
                f"补丁格式校验失败: {target_file}",
                None,
                None,
                None,
                False,
            )
        uri = pathlib.Path(os.path.abspath(patch_path)).as_uri()
        msg = (
            f"Candidate patch saved to {patch_path} ({len(diff_text.splitlines())} lines, "
            f"valid_unified_hunks={has_hunks})."
        )
        return msg, f"生成候选补丁: {target_file}", uri, target_file, patch_path, False

    return f"Error: unknown tool '{fn_name}'.", f"未知工具幻觉: {fn_name}", None, None, None, True


def run_master_worker_ticket(
    *,
    base_url: str,
    workspace_dir: str,
    objective: str,
    base_exec_explorer_fn: Callable[[str, str, Dict[str, Any]], Tuple[str, str, Optional[str]]],
    corpus_mgr: CorpusSnapshotManager,
    tracker: Any,
    router: Optional[UnidirectionalRouter] = None,
    profile_store: Optional[ChannelProfileStore] = None,
    api_key: str = "PROXY_MANAGED",
    http_json_fn: Optional[Callable[[str, str, Optional[Dict[str, Any]], float], Tuple[int, Any]]] = None,
    pick_online_model_fn: Optional[Callable[[str, Optional[str]], Optional[str]]] = None,
    conn_factory: Optional[Callable[[str, int, float, bool], Any]] = None,
    custom_tool_executor_fn: Optional[
        Callable[[str, str, Dict[str, Any], str], Tuple[str, str, Optional[str], Optional[str], Optional[str], bool]]
    ] = None,
    explicit_model: Optional[str] = None,
    default_model: Optional[str] = None,
    corpus_snapshot_id: Optional[str] = None,
    explicit_gear: Optional[str] = None,
    complexity: Literal["trivial", "standard", "hard"] = "standard",
    requires_reasoning: bool = True,
    wire_dialect: str = "openai_compat",
    tool_allowlist: Optional[List[str]] = None,
    entry_hints: Optional[List[str]] = None,
    acceptance_criteria: Optional[List[str]] = None,
    dirty_files: Optional[List[str]] = None,
    working_tree_overrides: Optional[Dict[str, str]] = None,
    verification_phase_prompt: Optional[str] = None,
    max_react_steps: int = 16,
    expected_steps: Optional[int] = None,
    heavy_context_output: bool = False,
    allow_host_rank20: bool = True,
    host_high_subagent_available: bool = True,
    resume_context: Optional[Dict[str, Any]] = None,
    queued_similar_tickets: int = 1,
    max_output_tokens: Optional[int] = None,
    raw_extra_params: Optional[Dict[str, Any]] = None,
    schedule_policy: str = "REALTIME",
    utc_now_override: Optional[datetime.datetime] = None,
    offpeak_max_wait_s: float = 0.0,
    auto_prewarm: bool = True,
    auto_escalate_on_stall: bool = True,
    group_label: Optional[str] = None,
    on_state_change_cb: Optional[Callable[[], None]] = None,
    audit_logger: Optional[Any] = None,
    preallocated_task_id: Optional[str] = None,
    cancel_event: Optional[threading.Event] = None,
) -> Dict[str, Any]:
    """
    Executes a v1.5.0 Master-Worker Sub-Agent Dispatch Envelope and returns a 5-State
    Result / Host-Handover Envelope (`PASS` | `FAIL` | `ESCALATE_TO_ANTIGRAVITY_FAST_SUBAGENT` |
    `ESCALATE_TO_ANTIGRAVITY_HIGH_SUBAGENT` | `ESCALATE_TO_MASTER_SELF`).
    """
    active_router = router or UnidirectionalRouter()
    active_profiles = profile_store or ChannelProfileStore()

    # AC 1: Immediate 5-Model Whitelist Validation BEFORE any work!
    requested_raw = explicit_model or default_model or "deepseek-v4-flash"
    init_spec = resolve_whitelist_model(requested_raw)

    # AC 5: Local target workspace missing -> PAYLOAD_FATAL (0 channel error count -> Rank 60)
    if not os.path.isdir(workspace_dir):
        handover = active_router.select_for_payload_fatal(
            remaining_steps=2,
            heavy_context_output=False,
            host_high_subagent_available=host_high_subagent_available,
            detail=f"workspace_dir_not_found:{workspace_dir}",
        )
        if preallocated_task_id:
            tracker.finish_task(
                preallocated_task_id,
                ok=False,
                actual_model=str(handover.canonical_model),
                error=f"workspace_dir_not_found:{workspace_dir}",
                fallback_from=init_spec.canonical_id,
                handover_status=str(handover.handover_status or ""),
            )
        if audit_logger is not None:
            audit_logger.record(
                category="FAULT",
                event_type="workspace_dir_not_found",
                channel=init_spec.canonical_id,
                task_id=preallocated_task_id or "",
                summary=f"[{init_spec.canonical_id}] 工作区路径不存在直交宿主 Rank 60 (免熔断 weight=0.0): {workspace_dir}",
                details={"workspace_dir": workspace_dir, "handover_status": handover.handover_status, "weight": 0.0},
            )
        if on_state_change_cb:
            on_state_change_cb()
        return {
            "protocol_version": "1.5",
            "ok": False,
            "status": handover.handover_status,
            "executive_summary": f"PAYLOAD_FATAL: workspace_dir does not exist ({workspace_dir}). Routed directly to Rank 60 without penalizing external channels.",
            "deliverables": {"unified_diff_path": None, "evidence_anchors": []},
            "resume_context": {"verified_facts": [], "failed_attempts_log": []},
            "routing_audit": {
                "requested_model": requested_raw,
                "initial_model": init_spec.canonical_id,
                "final_model": handover.canonical_model,
                "initial_rank": init_spec.rank,
                "final_rank": handover.rank,
                "effective_gear": explicit_gear or "AUTO",
                "effective_effort": "host",
                "escalation_hops": 0,
                "escalation_reasons": [handover.reason],
            },
            "telemetry": {
                "ttft_ms": None,
                "prompt_cache_hit_tokens": 0,
                "prompt_cache_miss_tokens": 0,
                "cache_hit_ratio": 0.0,
                "reasoning_tokens": 0,
                "total_output_tokens": 0,
                "saved_usd": 0.0,
                "elapsed_ms": 0,
            },
        }

    # OFFPEAK_BATCH UTC Peak Deferral / Queue Policy (PRD Section 5.4)
    billing_now = inspect_billing_window(utc_now_override)
    if schedule_policy in ("OFFPEAK_BATCH", "OFFPEAK_DEFER_IF_PEAK") and not billing_now["is_offpeak"]:
        wait_needed_s = billing_now["minutes_until_offpeak"] * 60.0
        if offpeak_max_wait_s > 0 and wait_needed_s <= offpeak_max_wait_s:
            time.sleep(wait_needed_s)
            billing_now = inspect_billing_window()
        else:
            return {
                "protocol_version": "1.5",
                "ok": True,
                "status": "DEFERRED_OFFPEAK_QUEUE",
                "schedule_policy": schedule_policy,
                "billing_window": billing_now,
                "executive_summary": (
                    f"工单已按 {schedule_policy} 策略进入离峰等待队列：当前处于 UTC 高峰时段 ({billing_now['utc_iso']})，"
                    f"距离下一段五折离峰窗口还有约 {billing_now['minutes_until_offpeak']} 分钟。"
                ),
                "routing_audit": {
                    "requested_model": requested_raw,
                    "initial_model": init_spec.canonical_id,
                    "final_model": init_spec.canonical_id,
                    "initial_rank": init_spec.rank,
                    "final_rank": init_spec.rank,
                    "effective_gear": explicit_gear or "AUTO",
                    "effective_effort": "deferred",
                    "escalation_hops": 0,
                    "escalation_reasons": [],
                },
            }

    snapshot_rec = corpus_mgr.get_internal(corpus_snapshot_id) if corpus_snapshot_id else None
    if corpus_snapshot_id and not snapshot_rec:
        return {
            "protocol_version": "1.5",
            "ok": False,
            "status": "FAIL",
            "error": f"corpus_snapshot_id '{corpus_snapshot_id}' not found. Build it via ccswitch_corpus_snapshot first.",
        }

    prefix_tokens = int(snapshot_rec["estimated_prefix_tokens"]) if snapshot_rec else 512
    max_steps = max(2, min(32, int(max_react_steps or 16)))
    exp_steps = max(1, int(expected_steps if expected_steps is not None else min(6, max(2, max_steps // 3))))
    allowed_tools = list(tool_allowlist) if tool_allowlist is not None else list(ALL_FROZEN_TOOL_NAMES)

    task_prof = TaskProfile(
        prefix_tokens=prefix_tokens,
        requires_reasoning=requires_reasoning,
        complexity=complexity,
        retry_count=0,
        expected_react_steps=exp_steps,
        queued_similar_tickets=max(1, int(queued_similar_tickets or 1)),
        per_step_cot_saving_tokens=2500,
        corpus_snapshot_id=corpus_snapshot_id or "",
    )
    decision = route_reasoning_gear(
        task_prof,
        explicit_gear=explicit_gear,
        warm_registry=corpus_mgr.warm_registry,
    )

    has_images = bool(snapshot_rec and snapshot_rec.get("image_count", 0) > 0)
    ds_vision_blocked = bool(
        has_images and active_profiles.get("deepseek-v4-flash").supports_vision is False
    )

    # Step 1 Routing: Initial / Channel-Breaker Selection
    excluded_channels: Set[str] = set()
    escalation_reasons: List[str] = []
    escalation_hops = 0

    cur_sel = active_router.select_for_initial_or_channel_fault(
        requested_model=requested_raw,
        current_rank=init_spec.rank,
        expected_steps=exp_steps,
        remaining_steps=max_steps,
        allow_host_rank20=allow_host_rank20,
        requires_reasoning=requires_reasoning,
        has_images_and_relay_no_vision=ds_vision_blocked,
        heavy_context_output=heavy_context_output,
        host_high_subagent_available=host_high_subagent_available,
        excluded_channels=excluded_channels,
    )
    if cur_sel.canonical_model != init_spec.canonical_id:
        escalation_reasons.append(cur_sel.reason)

    t_ticket_start = time.monotonic()

    def _emit_host_handover_envelope(
        sel: Any,
        summary_msg: str,
        verified_facts: List[str],
        failed_log: List[Dict[str, Any]],
        patch_p: Optional[str],
        anchors: List[str],
        ttft_val: Optional[int],
        hit_tok: int,
        miss_tok: int,
        r_tok: int,
        out_tok: int,
        saved_val: float,
        eff_str: str,
        cur_task_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        elapsed_ms = int(round((time.monotonic() - t_ticket_start) * 1000))
        denom = hit_tok + miss_tok
        if audit_logger is not None:
            audit_logger.record(
                category="ESCALATION",
                event_type="dispatch_host_handover",
                channel=init_spec.canonical_id,
                task_id=cur_task_id or "",
                summary=(
                    f"[{init_spec.canonical_id} -> {sel.canonical_model}] "
                    f"子代理工单移交宿主接管 ({sel.handover_status}, Rank {sel.rank})"
                ),
                details={
                    "initial_model": init_spec.canonical_id,
                    "handover_target": sel.canonical_model,
                    "handover_status": sel.handover_status,
                    "final_rank": sel.rank,
                    "escalation_hops": escalation_hops,
                    "escalation_reasons": escalation_reasons,
                    "ttft_ms": ttft_val,
                    "elapsed_ms": elapsed_ms,
                    "summary": summary_msg[:240],
                },
            )
        if on_state_change_cb:
            on_state_change_cb()
        env_out: Dict[str, Any] = {
            "protocol_version": "1.5",
            "ok": False,
            "status": sel.handover_status,
            "recommended_host_action": {
                "subagent_model": sel.recommended_host_model,
                "anti_downgrade_rule": (
                    "If Model='flash' quota is exhausted, re-call ccswitch_dispatch with allow_host_rank20=False and resume_context."
                    if sel.rank == 20
                    else "NEVER downgrade Rank 60 to Model='flash'; if high-tier subagent quota is exhausted, execute directly as Master Self."
                ),
            },
            "executive_summary": summary_msg,
            "deliverables": {
                "unified_diff_path": patch_p,
                "evidence_anchors": anchors,
                "verified_facts": verified_facts,
            },
            "resume_context": {
                "objective": objective,
                "verified_facts": verified_facts,
                "failed_attempts_log": failed_log[-4:],
                "evidence_anchors": anchors,
                "prior_rank": sel.rank,
            },
            "routing_audit": {
                "requested_model": requested_raw,
                "initial_model": init_spec.canonical_id,
                "final_model": sel.canonical_model,
                "initial_rank": init_spec.rank,
                "final_rank": sel.rank,
                "effective_gear": decision.gear,
                "effective_effort": eff_str,
                "escalation_hops": escalation_hops,
                "escalation_reasons": escalation_reasons,
            },
            "telemetry": {
                "ttft_ms": ttft_val,
                "prompt_cache_hit_tokens": hit_tok,
                "prompt_cache_miss_tokens": miss_tok,
                "cache_hit_ratio": round(hit_tok / denom, 4) if denom > 0 else 0.0,
                "reasoning_tokens": r_tok,
                "total_output_tokens": out_tok,
                "saved_usd": round(saved_val, 6),
                "elapsed_ms": elapsed_ms,
            },
        }
        if cur_task_id:
            env_out["task_id"] = cur_task_id
        return env_out

    # Immediate Host Handover if initial external channel(s) are tripped!
    if cur_sel.kind == "HOST_HANDOVER":
        entry_tid = tracker.start_task(
            kind="subagent",
            title=objective,
            requested_model=init_spec.canonical_id,
            workspace_dir=workspace_dir,
            group_label=group_label or f"子代理工单 · Rank {init_spec.rank}",
            permission_mode=f"{decision.gear} (Rank {init_spec.rank})",
            explicit_task_id=preallocated_task_id,
        )
        tracker.finish_task(
            entry_tid,
            ok=False,
            actual_model=str(cur_sel.canonical_model),
            error=cur_sel.reason,
            fallback_from=init_spec.canonical_id,
            handover_status=str(cur_sel.handover_status or ""),
        )
        return _emit_host_handover_envelope(
            cur_sel,
            summary_msg=f"External channel unavailable on dispatch entry: {cur_sel.reason}",
            verified_facts=list((resume_context or {}).get("verified_facts") or []),
            failed_log=list((resume_context or {}).get("failed_attempts_log") or []),
            patch_p=None,
            anchors=list((resume_context or {}).get("evidence_anchors") or []),
            ttft_val=None,
            hit_tok=0,
            miss_tok=0,
            r_tok=0,
            out_tok=0,
            saved_val=0.0,
            eff_str="host_handover",
            cur_task_id=entry_tid,
        )

    cur_model = cur_sel.canonical_model
    cur_spec = SPEC_BY_CANONICAL[cur_model]
    cur_rank = cur_sel.rank
    cur_is_probe = cur_sel.is_half_open_probe

    task_id = tracker.start_task(
        kind="subagent",
        title=objective,
        requested_model=cur_model,
        workspace_dir=workspace_dir,
        group_label=group_label or f"子代理工单 · Rank {cur_rank}",
        permission_mode=f"{decision.gear} (Rank {cur_rank})",
        explicit_task_id=preallocated_task_id,
    )
    tracker.update_task(
        task_id,
        gear=decision.gear,
        pool_tag=decision.pool_tag,
        corpus_snapshot_id=corpus_snapshot_id or "",
    )

    # Optional Anchor-Then-Burst Pre-Warm Fence when bound to a cold >32K snapshot & >=2 tickets
    prewarm_result: Optional[Dict[str, Any]] = None
    if (
        snapshot_rec
        and auto_prewarm
        and cur_spec.family == "deepseek"
        and prefix_tokens >= PREWARM_DEFAULT_MIN_TOKENS
        and queued_similar_tickets >= 2
        and not corpus_mgr.warm_registry.is_warm(corpus_snapshot_id or "", decision.gear)
    ):
        tracker.add_step(
            task_id,
            f"预热栅栏检查: 快照 {corpus_snapshot_id} ({decision.gear})",
            current_action=f"正在执行 Anchor-Then-Burst 单步预热 ({corpus_snapshot_id})...",
        )
        prewarm_result = corpus_mgr.ensure_anchor_prewarmed(
            snapshot_id=corpus_snapshot_id,  # type: ignore[arg-type]
            model=cur_model,
            decision=decision,
            wire_dialect=wire_dialect,
            base_url=base_url,
            api_key=api_key,
            profile_store=active_profiles,
            conn_factory=conn_factory,
            include_frozen_tools=True,
        )

    def _build_layer3_ticket(target_model_id: str) -> str:
        sections = [
            "[DISPATCH_TICKET]",
            f"Objective: {objective.strip()}",
            f"[TOOL_ALLOWLIST]: {', '.join(allowed_tools) if allowed_tools else '(none - answer directly)'}",
            f"[REASONING_GEAR]: {decision.gear} ({decision.pool_tag})",
        ]
        if entry_hints:
            sections.append("Entry Hints:\n" + "\n".join(f"- {h}" for h in entry_hints))
        if acceptance_criteria:
            sections.append("Acceptance Criteria:\n" + "\n".join(f"- {c}" for c in acceptance_criteria))
        if resume_context:
            rc_facts = resume_context.get("verified_facts") or []
            rc_fails = resume_context.get("failed_attempts_log") or []
            rc_lines = ["[RESUME_CONTEXT]"]
            if rc_facts:
                rc_lines.append("Verified Facts:\n" + "\n".join(f"- {f}" for f in rc_facts))
            if rc_fails:
                rc_lines.append("Prior Failed Attempts:\n" + json.dumps(rc_fails[-4:], ensure_ascii=False))
            sections.append("\n".join(rc_lines))
        # PRD Section 5.3: Inject `[STATE]` breadcrumb contract whenever `OPAQUE_COT_STRIPPED` is flagged!
        if active_profiles.get(target_model_id).opaque_cot_stripped:
            sections.append(ANTI_AMNESIA_STATE_CONTRACT)
        return "\n\n".join(sections)

    messages = corpus_mgr.build_layered_messages(
        snapshot_rec,
        layer3_ticket_text=_build_layer3_ticket(cur_model),
        include_dirty_overrides=True,
        extra_dirty_files=dirty_files,
        explicit_working_tree_overrides=working_tree_overrides,
    )

    scoreboard = TicketCapabilityScoreboard()
    if resume_context and isinstance(resume_context.get("failed_attempts_log"), list):
        scoreboard.failed_attempts_log.extend(resume_context["failed_attempts_log"])

    agg_hit_tokens = 0
    agg_miss_tokens = 0
    agg_prompt_tokens = 0
    agg_output_tokens = 0
    agg_reasoning_tokens = 0
    agg_saved_usd = 0.0
    any_cache_reported = False
    any_stripped_reasoning = False
    any_relay_jitter = False
    first_ttft_ms: Optional[int] = None
    last_effective_effort = decision.effort_str
    all_self_healed: List[str] = []

    blocked_tool_attempts = 0
    state_breadcrumbs_emitted = 0
    anti_amnesia_contract_injected_in_loop = active_profiles.get(cur_model).opaque_cot_stripped
    saved_patch_path: Optional[str] = None
    evidence_anchors: List[str] = list((resume_context or {}).get("evidence_anchors") or [])
    verified_facts_log: List[str] = list((resume_context or {}).get("verified_facts") or [])
    steps_consumed = 0
    phase_gc_done = False

    try:
        step = 1
        while step <= max_steps:
            if cancel_event is not None and cancel_event.is_set():
                tracker.finish_task(task_id, ok=False, error="工单已由调用方主动取消 (cancel_job_id)")
                if on_state_change_cb:
                    on_state_change_cb()
                return {
                    "protocol_version": "1.5",
                    "ok": False,
                    "task_id": task_id,
                    "job_id": task_id,
                    "status": "CANCELLED",
                    "executive_summary": "工单已由调用方通过 cancel_job_id 主动停止。",
                    "deliverables": {"unified_diff_path": saved_patch_path, "evidence_anchors": evidence_anchors},
                    "resume_context": {
                        "verified_facts": verified_facts_log[-8:],
                        "failed_attempts_log": scoreboard.failed_attempts_log[-4:],
                        "evidence_anchors": evidence_anchors,
                    },
                }
            tracker.update_task(
                task_id,
                requested_model=cur_model,
                gear=decision.gear,
                pool_tag=decision.pool_tag,
                current_action=f"[Rank {cur_rank} · {cur_model}] 第 {step}/{max_steps} 轮 SSE 流式推理中...",
            )

            sticky_id = (
                f"ccswitch_{corpus_snapshot_id}_{decision.gear}"
                if (corpus_snapshot_id and cur_spec.family == "deepseek")
                else None
            )

            live_astra_eff: Optional[str] = None
            if conn_factory is None and cur_spec.family == "gpt_astra":
                if decision.gear == "G0":
                    live_astra_eff = "low"
                elif decision.gear == "G1":
                    live_astra_eff = "medium"
                elif decision.gear == "G2":
                    # Align G2 multi-step ReAct worker turns with Codex CLI (`model_reasoning_effort = "high"`)
                    # so each step completes well inside upstream 300s Go relay HTTP stream walls.
                    live_astra_eff = "high"
                elif active_profiles.get(cur_model).upstream_300s_wall_seen:
                    live_astra_eff = "high"

            eff_req_max_tok: Optional[int] = (
                None
                if (conn_factory is None and cur_spec.family in ("gpt_sol", "gpt_astra") and max_output_tokens == 131_072)
                else max_output_tokens
            )
            live_soft_deadline: Optional[float] = 270.0 if conn_factory is None else None

            sse_res, audit_meta = call_whitelist_sse(
                base_url=base_url,
                api_key=api_key,
                spec=cur_spec,
                profile_store=active_profiles,
                messages=messages,
                gear=decision.gear,
                is_ping=False,
                is_prewarm=False,
                wire_dialect="SELF_HOSTED_RAW" if wire_dialect == "vllm_native" else "OPENAI_RELAY",
                tools=FROZEN_WORKER_TOOLS,
                tool_choice="auto",
                requested_max_tokens=eff_req_max_tok,
                raw_extra_params=raw_extra_params,
                sticky_session_id=sticky_id,
                soft_total_deadline_s=live_soft_deadline,
                allow_partial_text_salvage=True,
                advisory_effort_override=live_astra_eff,
                conn_factory=conn_factory,
            )
            last_effective_effort = str(audit_meta.get("effective_effort") or last_effective_effort)
            for note in sse_res.self_healed_notes:
                if note not in all_self_healed:
                    all_self_healed.append(note)
                    if audit_logger is not None:
                        audit_logger.record(
                            category="SELF_HEAL",
                            event_type="dialect_or_wire_self_heal",
                            channel=cur_model,
                            task_id=task_id,
                            summary=f"[{cur_model}] 自动方言/协议自愈: {note} (生效档位={last_effective_effort})",
                            details={
                                "note": note,
                                "wire_endpoint": audit_meta.get("wire_endpoint"),
                                "effective_effort": last_effective_effort,
                                "step": step,
                            },
                        )

            # Bucket 1: PAYLOAD_FATAL -> 0.0 channel penalty + zero external retries + immediate Rank 60 (AC 5)
            if sse_res.fault.bucket == "PAYLOAD_FATAL":
                active_router.record_call_fault(cur_model, sse_res.fault, is_probe=cur_is_probe)
                if audit_logger is not None:
                    audit_logger.record(
                        category="FAULT",
                        event_type="payload_fatal_abort",
                        channel=cur_model,
                        task_id=task_id,
                        summary=f"[{cur_model}] 载荷硬错误直交宿主 Rank 60 (免熔断 weight=0.0): {sse_res.fault.reason_code}",
                        details={"fault_code": sse_res.fault.reason_code, "detail": sse_res.fault.detail[:240], "weight": 0.0},
                    )
                handover = active_router.select_for_payload_fatal(
                    remaining_steps=max(1, max_steps - step + 1),
                    heavy_context_output=heavy_context_output,
                    host_high_subagent_available=host_high_subagent_available,
                    detail=sse_res.fault.detail,
                )
                escalation_reasons.append(handover.reason)
                tracker.finish_task(
                    task_id,
                    ok=False,
                    actual_model=str(handover.canonical_model),
                    error=handover.reason,
                    fallback_from=cur_model,
                    handover_status=str(handover.handover_status or ""),
                )
                return _emit_host_handover_envelope(
                    handover,
                    summary_msg=f"PAYLOAD_FATAL ({sse_res.fault.reason_code}): {sse_res.fault.detail}",
                    verified_facts=verified_facts_log,
                    failed_log=scoreboard.failed_attempts_log,
                    patch_p=saved_patch_path,
                    anchors=evidence_anchors,
                    ttft_val=first_ttft_ms,
                    hit_tok=agg_hit_tokens,
                    miss_tok=agg_miss_tokens,
                    r_tok=agg_reasoning_tokens,
                    out_tok=agg_output_tokens,
                    saved_val=agg_saved_usd,
                    eff_str=last_effective_effort,
                    cur_task_id=task_id,
                )

            # Bucket 2: CHANNEL_FAULT -> record channel window fault + step strictly upward (AC 1, AC 3, AC 4)
            if sse_res.fault.bucket == "CHANNEL_FAULT":
                active_router.record_call_fault(cur_model, sse_res.fault, is_probe=cur_is_probe)
                if audit_logger is not None:
                    audit_logger.record(
                        category="FAULT",
                        event_type="channel_fault",
                        channel=cur_model,
                        task_id=task_id,
                        summary=f"[{cur_model}] 通道故障 ({sse_res.fault.reason_code}, weight={sse_res.fault.weight}): {sse_res.fault.detail[:140]}",
                        details={
                            "fault_code": sse_res.fault.reason_code,
                            "weight": sse_res.fault.weight,
                            "http_status": sse_res.http_status,
                            "ttft_ms": sse_res.ttft_ms,
                            "elapsed_ms": sse_res.elapsed_ms,
                            "detail": sse_res.fault.detail[:240],
                        },
                    )
                prev_model = cur_model
                excluded_channels.add(prev_model)
                next_sel = active_router.select_for_initial_or_channel_fault(
                    requested_model=requested_raw,
                    current_rank=cur_rank,
                    expected_steps=exp_steps,
                    remaining_steps=max(1, max_steps - step + 1),
                    allow_host_rank20=allow_host_rank20,
                    requires_reasoning=requires_reasoning,
                    has_images_and_relay_no_vision=ds_vision_blocked,
                    heavy_context_output=heavy_context_output,
                    host_high_subagent_available=host_high_subagent_available,
                    excluded_channels=excluded_channels,
                )
                esc_msg = f"channel_fault:{prev_model}({sse_res.fault.reason_code})->{next_sel.canonical_model}(Rank {next_sel.rank})"
                escalation_reasons.append(esc_msg)
                tracker.add_step(task_id, f"通道故障单向升级: {esc_msg}")

                if next_sel.kind == "HOST_HANDOVER":
                    tracker.finish_task(
                        task_id,
                        ok=False,
                        actual_model=str(next_sel.canonical_model),
                        error=esc_msg,
                        fallback_from=prev_model,
                        handover_status=str(next_sel.handover_status or ""),
                    )
                    return _emit_host_handover_envelope(
                        next_sel,
                        summary_msg=f"Channel fault on {prev_model} ({sse_res.fault.reason_code}); escalated upward to {next_sel.canonical_model} (Rank {next_sel.rank}).",
                        verified_facts=verified_facts_log,
                        failed_log=scoreboard.failed_attempts_log,
                        patch_p=saved_patch_path,
                        anchors=evidence_anchors,
                        ttft_val=first_ttft_ms,
                        hit_tok=agg_hit_tokens,
                        miss_tok=agg_miss_tokens,
                        r_tok=agg_reasoning_tokens,
                        out_tok=agg_output_tokens,
                        saved_val=agg_saved_usd,
                        eff_str=last_effective_effort,
                        cur_task_id=task_id,
                    )

                # External upward channel switch: scrub heterogeneous `reasoning_content` if mid-trajectory!
                if len(messages) > 2:
                    messages = scrub_messages_for_hot_handover(
                        messages,
                        from_model=prev_model,
                        to_model=next_sel.canonical_model,
                        escalation_reason=sse_res.fault.reason_code,
                        failed_attempts_log=scoreboard.failed_attempts_log,
                    )
                else:
                    messages = corpus_mgr.build_layered_messages(
                        snapshot_rec,
                        layer3_ticket_text=_build_layer3_ticket(next_sel.canonical_model),
                        include_dirty_overrides=True,
                        extra_dirty_files=dirty_files,
                        explicit_working_tree_overrides=working_tree_overrides,
                    )
                cur_model = next_sel.canonical_model
                cur_spec = SPEC_BY_CANONICAL[cur_model]
                cur_rank = next_sel.rank
                cur_is_probe = next_sel.is_half_open_probe
                scoreboard.reset_for_new_leg()
                if on_state_change_cb:
                    on_state_change_cb()
                # Retry current step number on the upgraded channel without charging a ReAct step
                continue

            # Bucket 2B: TICKET_SEMANTIC_FAULT on SSE stream (e.g. `heavy_cot_deadline_exceeded` where channel
            # proved alive with HTTP 200 + active CoT) -> 0.0 channel breaker penalty + upward ticket escalation!
            if sse_res.fault.bucket == "TICKET_SEMANTIC_FAULT":
                active_router.record_call_fault(cur_model, sse_res.fault, is_probe=cur_is_probe)
                if audit_logger is not None:
                    audit_logger.record(
                        category="FAULT",
                        event_type="heavy_cot_deadline_exempted",
                        channel=cur_model,
                        task_id=task_id,
                        summary=f"[{cur_model}] 重度思考超单次时限免熔断 (weight=0.0, TTFT={sse_res.ttft_ms}ms)，单工单向上提权",
                        details={
                            "fault_code": sse_res.fault.reason_code,
                            "weight": 0.0,
                            "ttft_ms": sse_res.ttft_ms,
                            "elapsed_ms": sse_res.elapsed_ms,
                            "detail": sse_res.fault.detail[:240],
                        },
                    )
                prev_model = cur_model
                excluded_channels.add(prev_model)
                next_sel = active_router.select_for_capability_escalation(
                    initial_rank=init_spec.rank,
                    current_rank=cur_rank,
                    escalation_hops_so_far=escalation_hops,
                    expected_steps=exp_steps,
                    remaining_steps=max(1, max_steps - step + 1),
                    allow_host_rank20=allow_host_rank20,
                    requires_reasoning=requires_reasoning,
                    heavy_context_output=heavy_context_output,
                    host_high_subagent_available=host_high_subagent_available,
                    excluded_channels=excluded_channels,
                    trigger_reason=sse_res.fault.reason_code,
                )
                escalation_hops += 1
                hop_desc = f"heavy_cot_exempt:{prev_model}({sse_res.fault.reason_code})->{next_sel.canonical_model}(Rank {next_sel.rank})"
                escalation_reasons.append(hop_desc)
                tracker.add_step(task_id, f"重思考超时免熔断提权: {hop_desc}")
                if next_sel.kind == "HOST_HANDOVER":
                    tracker.finish_task(
                        task_id,
                        ok=False,
                        actual_model=str(next_sel.canonical_model),
                        error=hop_desc,
                        fallback_from=prev_model,
                        handover_status=str(next_sel.handover_status or ""),
                    )
                    return _emit_host_handover_envelope(
                        next_sel,
                        summary_msg=f"Heavy CoT exceeded single-call deadline on {prev_model} (breaker exempted) -> escalated to {next_sel.canonical_model} (Rank {next_sel.rank}).",
                        verified_facts=verified_facts_log,
                        failed_log=scoreboard.failed_attempts_log,
                        patch_p=saved_patch_path,
                        anchors=evidence_anchors,
                        ttft_val=first_ttft_ms,
                        hit_tok=agg_hit_tokens,
                        miss_tok=agg_miss_tokens,
                        r_tok=agg_reasoning_tokens,
                        out_tok=agg_output_tokens,
                        saved_val=agg_saved_usd,
                        eff_str=last_effective_effort,
                        cur_task_id=task_id,
                    )
                messages = scrub_messages_for_hot_handover(
                    messages,
                    from_model=prev_model,
                    to_model=next_sel.canonical_model,
                    escalation_reason=sse_res.fault.reason_code,
                    failed_attempts_log=scoreboard.failed_attempts_log,
                )
                cur_model = next_sel.canonical_model
                cur_spec = SPEC_BY_CANONICAL[cur_model]
                cur_rank = next_sel.rank
                cur_is_probe = next_sel.is_half_open_probe
                scoreboard.reset_for_new_leg()
                if on_state_change_cb:
                    on_state_change_cb()
                continue

            # Valid 200 SSE Response (`NONE` fault bucket)
            active_router.record_call_fault(cur_model, sse_res.fault, is_probe=cur_is_probe)
            cur_is_probe = False
            steps_consumed += 1
            if first_ttft_ms is None and sse_res.ttft_ms is not None:
                first_ttft_ms = sse_res.ttft_ms

            raw_reasoning = sse_res.reasoning_content
            step_kv = extract_kv_telemetry(
                sse_res.usage,
                utc_now=utc_now_override,
                gateway_stripped_reasoning=bool(active_profiles.get(cur_model).opaque_cot_stripped),
                expected_shared_cache=bool(snapshot_rec and cur_spec.family == "deepseek"),
            )
            if step_kv["reasoning_tokens"] > 0 and not raw_reasoning:
                any_stripped_reasoning = True
                active_profiles.update(cur_model, opaque_cot_stripped=True)

            if step_kv["cache_reported"]:
                any_cache_reported = True
            agg_hit_tokens += step_kv["prompt_cache_hit_tokens"]
            agg_miss_tokens += step_kv["prompt_cache_miss_tokens"]
            agg_prompt_tokens += step_kv["prompt_tokens"]
            agg_output_tokens += step_kv["total_output_tokens"]
            agg_reasoning_tokens += step_kv["reasoning_tokens"]
            agg_saved_usd += step_kv["saved_usd"]

            if snapshot_rec and corpus_snapshot_id and cur_spec.family == "deepseek":
                non_sticky = corpus_mgr.record_pool_hit_telemetry(
                    corpus_snapshot_id,
                    decision.gear,
                    step_kv,
                    profile_store=active_profiles,
                    canonical_model=cur_model,
                )
                if non_sticky:
                    any_relay_jitter = True

            tracker.update_task(
                task_id,
                actual_model=cur_model,
                usage={
                    "prompt_tokens": agg_prompt_tokens,
                    "completion_tokens": agg_output_tokens,
                    "total_tokens": agg_prompt_tokens + agg_output_tokens,
                    "prompt_cache_hit_tokens": agg_hit_tokens,
                    "prompt_cache_miss_tokens": agg_miss_tokens,
                    "completion_tokens_details": {"reasoning_tokens": agg_reasoning_tokens},
                },
                kv_telemetry={
                    "cache_reported": any_cache_reported,
                    "cache_hit_ratio": round(agg_hit_tokens / max(1, agg_hit_tokens + agg_miss_tokens), 4),
                    "prompt_cache_hit_tokens": agg_hit_tokens,
                    "prompt_cache_miss_tokens": agg_miss_tokens,
                    "reasoning_tokens": agg_reasoning_tokens,
                    "saved_usd": round(agg_saved_usd, 6),
                    "ttft_ms": sse_res.ttft_ms,
                    "effective_effort": last_effective_effort,
                    "gateway_stripped_reasoning": any_stripped_reasoning,
                    "relay_pool_jitter_warning": any_relay_jitter,
                },
            )

            tool_calls = sse_res.tool_calls
            content_txt = sse_res.content or ""

            if not tool_calls:
                # PRD Section 5.2: Mid-turn `role="system"` ONLY on explicit phase switch!
                if verification_phase_prompt and not phase_gc_done:
                    phase_gc_done = True
                    messages.append({
                        "role": "assistant",
                        "content": content_txt,
                        "reasoning_content": raw_reasoning or "",
                    })
                    messages.append({
                        "role": "system",
                        "content": f"[PHASE_2_VERIFICATION_ANCHOR] {verification_phase_prompt}",
                    })
                    tracker.add_step(task_id, "阶段切换：注入中段 System 锚点回收旧阶段思考链，进入独立验证阶段")
                    step += 1
                    continue

                active_router.record_ticket_completion(cur_model, escalated_for_capability=False)
                tracker.add_step(task_id, f"[Rank {cur_rank} · {cur_model}] 第 {step} 轮收敛输出结论")
                break

            # Count `[STATE]` progress breadcrumb if present alongside `tool_calls` (PRD Section 5.3)
            if STATE_BREADCRUMB_RE.search(content_txt):
                state_breadcrumbs_emitted += 1
                verified_facts_log.append(content_txt.strip().splitlines()[0][:160])

            # PRD Section 5.3: Always preserve `"reasoning_content": msg.get("reasoning_content") or ""`!
            assistant_msg: Dict[str, Any] = {
                "role": "assistant",
                "content": content_txt,
                "tool_calls": tool_calls,
                "reasoning_content": raw_reasoning or "",
            }
            messages.append(assistant_msg)

            step_tool_messages: List[Dict[str, Any]] = []
            step_had_fault = False
            step_error_texts: List[str] = []
            step_hallucinations = 0

            for tc in tool_calls:
                fn = tc.get("function") or {}
                fn_name = str(fn.get("name") or "")
                raw_args = fn.get("arguments") or "{}"
                try:
                    fn_args = json.loads(raw_args) if isinstance(raw_args, str) else dict(raw_args)
                except Exception:
                    fn_args = {}

                if fn_name not in allowed_tools:
                    blocked_tool_attempts += 1
                    step_hallucinations += 1
                    tool_out = (
                        f"Error: Tool '{fn_name}' is disabled for this ticket by execution_guard.tool_allowlist. "
                        f"Permitted tools: {allowed_tools}"
                    )
                    step_label = f"权限硬拦截: {fn_name} 不在工单白名单内"
                    file_uri = None
                    step_had_fault = True
                    step_error_texts.append(tool_out)
                else:
                    if custom_tool_executor_fn is not None:
                        tool_out, step_label, file_uri, anchor, patch_p, is_halluc = custom_tool_executor_fn(
                            workspace_dir, fn_name, fn_args, task_id
                        )
                    else:
                        tool_out, step_label, file_uri, anchor, patch_p, is_halluc = execute_frozen_worker_tool(
                            workspace_dir,
                            fn_name,
                            fn_args,
                            base_exec_explorer_fn,
                            task_id,
                        )
                    if is_halluc:
                        step_hallucinations += 1
                    if anchor and anchor not in evidence_anchors:
                        evidence_anchors.append(anchor)
                        verified_facts_log.append(f"Inspected {anchor}")
                    if patch_p:
                        saved_patch_path = patch_p
                    if tool_out.startswith(("Error:", "Access denied:", "Tool execution error", "CompileError:", "TestFailed:")):
                        step_had_fault = True
                        step_error_texts.append(f"{fn_name}: {tool_out[:220]}")

                tracker.add_step(
                    task_id,
                    step_label,
                    detail=canonical_json(fn_args),
                    file_uri=file_uri,
                    current_action=f"[Rank {cur_rank} · {cur_model}] 第 {step}/{max_steps} 轮：{step_label}",
                )
                step_tool_messages.append({
                    "role": "tool",
                    "tool_call_id": str(tc.get("id") or f"call_{step}"),
                    "content": tool_out,
                })

            # If `OPAQUE_COT_STRIPPED` was first detected on Turn 1, inject anti-amnesia contract via tool tail
            # so Layer 0-2 prefix stays 100% immutable while turns 2..N emit `[STATE]` breadcrumbs!
            if (
                active_profiles.get(cur_model).opaque_cot_stripped
                and not anti_amnesia_contract_injected_in_loop
                and step_tool_messages
            ):
                anti_amnesia_contract_injected_in_loop = True
                step_tool_messages[-1]["content"] += f"\n\n{ANTI_AMNESIA_STATE_CONTRACT}"

            # PRD Section 5.2: Lossless `role="tool"` tail `[SUPERVISOR]` nudge at `max_react_steps - 2`!
            remaining = max_steps - step
            if remaining in (1, 2) and step_tool_messages:
                step_tool_messages[-1]["content"] += (
                    f"\n\n[SUPERVISOR] 剩余工具调用配额仅 {remaining} 次。"
                    "立即停止发散搜索，汇总当前已确认的代码与行号证据（如需补丁立即调用 propose_patch）并输出最终结论。"
                )
                if remaining == 2:
                    tracker.add_step(task_id, "无损督导插桩：已于 role='tool' 尾部追加倒数 2 步收敛指令")

            messages.extend(step_tool_messages)

            # Evaluate Ticket Capability Scoreboard for Real-Time Mid-Ticket Escalation (PRD 3.5 & AC 4)
            cap_trigger = (
                scoreboard.record_step(
                    model=cur_model,
                    step_index=step,
                    had_fault=step_had_fault,
                    error_texts=step_error_texts,
                    protocol_hallucination_count=step_hallucinations,
                )
                if auto_escalate_on_stall
                else None
            )

            if cap_trigger is not None:
                # Record ticket semantic escalation on current channel (does NOT add CHANNEL_FAULT weight!)
                active_router.record_ticket_completion(cur_model, escalated_for_capability=True)
                prev_model = cur_model
                next_sel = active_router.select_for_capability_escalation(
                    initial_rank=init_spec.rank,
                    current_rank=cur_rank,
                    escalation_hops_so_far=escalation_hops,
                    expected_steps=exp_steps,
                    remaining_steps=max(1, max_steps - step),
                    allow_host_rank20=allow_host_rank20,
                    requires_reasoning=requires_reasoning,
                    heavy_context_output=heavy_context_output,
                    host_high_subagent_available=host_high_subagent_available,
                    excluded_channels=excluded_channels,
                    trigger_reason=cap_trigger,
                )
                escalation_hops += 1
                hop_desc = f"capability_fault:{prev_model}({cap_trigger})->{next_sel.canonical_model}(Rank {next_sel.rank})"
                escalation_reasons.append(hop_desc)
                tracker.add_step(task_id, f"工单实时热提权 (第 {escalation_hops} 跳): {hop_desc}")
                if audit_logger is not None:
                    audit_logger.record(
                        category="ESCALATION",
                        event_type="ticket_capability_escalation",
                        channel=prev_model,
                        task_id=task_id,
                        summary=f"[{prev_model} -> {next_sel.canonical_model}] 工单热提权 (第 {escalation_hops} 跳, 触发={cap_trigger})",
                        details={
                            "from_model": prev_model,
                            "to_model": next_sel.canonical_model,
                            "target_rank": next_sel.rank,
                            "hop": escalation_hops,
                            "trigger": cap_trigger,
                        },
                    )

                if next_sel.kind == "HOST_HANDOVER":
                    tracker.finish_task(
                        task_id,
                        ok=False,
                        actual_model=str(next_sel.canonical_model),
                        error=hop_desc,
                        fallback_from=prev_model,
                        handover_status=str(next_sel.handover_status or ""),
                    )
                    return _emit_host_handover_envelope(
                        next_sel,
                        summary_msg=f"Ticket capability escalation ({cap_trigger}) after {step} steps on {prev_model} -> handed over to {next_sel.canonical_model} (Rank {next_sel.rank}).",
                        verified_facts=verified_facts_log,
                        failed_log=scoreboard.failed_attempts_log,
                        patch_p=saved_patch_path,
                        anchors=evidence_anchors,
                        ttft_val=first_ttft_ms,
                        hit_tok=agg_hit_tokens,
                        miss_tok=agg_miss_tokens,
                        r_tok=agg_reasoning_tokens,
                        out_tok=agg_output_tokens,
                        saved_val=agg_saved_usd,
                        eff_str=last_effective_effort,
                        cur_task_id=task_id,
                    )

                # Hot Handover across external channels: strip ALL historical `reasoning_content` + append `[ESCALATION_HANDOVER]`!
                messages = scrub_messages_for_hot_handover(
                    messages,
                    from_model=prev_model,
                    to_model=next_sel.canonical_model,
                    escalation_reason=cap_trigger,
                    failed_attempts_log=scoreboard.failed_attempts_log,
                )
                cur_model = next_sel.canonical_model
                cur_spec = SPEC_BY_CANONICAL[cur_model]
                cur_rank = next_sel.rank
                cur_is_probe = next_sel.is_half_open_probe
                anti_amnesia_contract_injected_in_loop = active_profiles.get(cur_model).opaque_cot_stripped
                scoreboard.reset_for_new_leg()
                if on_state_change_cb:
                    on_state_change_cb()

            step += 1
        else:
            # Exhausted `max_steps`: force a final tool-disabled synthesis turn on `cur_model`
            synth_msgs = list(messages) + [
                {
                    "role": "user",
                    "content": "[SUPERVISOR_FINALIZE] Tool quota exhausted. Produce your structured executive summary and evidence anchors immediately.",
                }
            ]
            synth_eff: Optional[str] = "high" if (conn_factory is None and cur_spec.family == "gpt_astra") else None
            synth_max_tok: Optional[int] = (
                None
                if (conn_factory is None and cur_spec.family in ("gpt_sol", "gpt_astra") and max_output_tokens == 131_072)
                else max_output_tokens
            )
            sse_fin, audit_fin = call_whitelist_sse(
                base_url=base_url,
                api_key=api_key,
                spec=cur_spec,
                profile_store=active_profiles,
                messages=synth_msgs,
                gear=decision.gear,
                is_ping=False,
                is_prewarm=False,
                wire_dialect="SELF_HOSTED_RAW" if wire_dialect == "vllm_native" else "OPENAI_RELAY",
                tools=FROZEN_WORKER_TOOLS,
                tool_choice="none",
                requested_max_tokens=synth_max_tok,
                soft_total_deadline_s=(270.0 if conn_factory is None else None),
                allow_partial_text_salvage=True,
                advisory_effort_override=synth_eff,
                conn_factory=conn_factory,
            )
            content_txt = (sse_fin.content or "").strip() or "Reached max_react_steps without final text."
            last_effective_effort = str(audit_fin.get("effective_effort") or last_effective_effort)
            active_router.record_ticket_completion(cur_model, escalated_for_capability=False)

        elapsed_ms = int(round((time.monotonic() - t_ticket_start) * 1000))
        final_anchors = _extract_evidence_anchors(content_txt, evidence_anchors)

        combined_usage: Dict[str, Any] = {
            "prompt_tokens": agg_prompt_tokens,
            "completion_tokens": agg_output_tokens,
            "total_tokens": agg_prompt_tokens + agg_output_tokens,
            "prompt_cache_hit_tokens": agg_hit_tokens,
            "prompt_cache_miss_tokens": agg_miss_tokens,
            "completion_tokens_details": {"reasoning_tokens": agg_reasoning_tokens},
        }
        if not any_cache_reported:
            combined_usage.pop("prompt_cache_hit_tokens", None)
            combined_usage.pop("prompt_cache_miss_tokens", None)

        final_telemetry = extract_kv_telemetry(
            combined_usage,
            utc_now=utc_now_override,
            gateway_stripped_reasoning=any_stripped_reasoning,
            expected_shared_cache=bool(snapshot_rec),
        )
        final_telemetry["ttft_ms"] = first_ttft_ms
        final_telemetry["elapsed_ms"] = elapsed_ms
        final_telemetry["relay_pool_jitter_warning"] = any_relay_jitter
        final_telemetry["state_breadcrumbs_emitted"] = state_breadcrumbs_emitted
        if all_self_healed:
            final_telemetry["self_healed_notes"] = all_self_healed

        tracker.finish_task(
            task_id,
            ok=True,
            actual_model=cur_model,
            result_preview=content_txt,
            error="",
            usage=combined_usage,
            fallback_from=init_spec.canonical_id if cur_model != init_spec.canonical_id else "",
        )
        tracker.update_task(
            task_id,
            gear=decision.gear,
            escalated_from=init_spec.canonical_id if cur_model != init_spec.canonical_id else "",
            pool_tag=decision.pool_tag,
            kv_telemetry=final_telemetry,
        )
        if audit_logger is not None:
            audit_logger.record(
                category="CALL_OK",
                event_type="dispatch_ticket_completed",
                channel=cur_model,
                task_id=task_id,
                summary=(
                    f"[{cur_model}] 子代理工单完结 PASS (步数={steps_consumed}, 档位={last_effective_effort}, "
                    f"TTFT={first_ttft_ms}ms, 耗时={round(elapsed_ms/1000.0, 1)}s, "
                    f"KV命中={round(float(final_telemetry.get('cache_hit_ratio') or 0)*100, 1)}%)"
                ),
                details={
                    "initial_model": init_spec.canonical_id,
                    "final_model": cur_model,
                    "steps_consumed": steps_consumed,
                    "effective_effort": last_effective_effort,
                    "escalation_hops": escalation_hops,
                    "ttft_ms": first_ttft_ms,
                    "elapsed_ms": elapsed_ms,
                    "kv_hit_ratio": final_telemetry.get("cache_hit_ratio"),
                    "reasoning_tokens": final_telemetry.get("reasoning_tokens"),
                    "output_tokens": final_telemetry.get("total_output_tokens"),
                },
            )
        if on_state_change_cb:
            on_state_change_cb()

        envelope: Dict[str, Any] = {
            "protocol_version": "1.5",
            "ok": True,
            "task_id": task_id,
            "status": "PASS",
            "executive_summary": content_txt.strip(),
            "deliverables": {
                "unified_diff_path": saved_patch_path,
                "evidence_anchors": final_anchors,
            },
            "resume_context": {
                "verified_facts": verified_facts_log[-8:],
                "failed_attempts_log": scoreboard.failed_attempts_log[-4:],
                "evidence_anchors": final_anchors,
            },
            "routing_audit": {
                "requested_model": requested_raw,
                "initial_model": init_spec.canonical_id,
                "final_model": cur_model,
                "initial_rank": init_spec.rank,
                "final_rank": cur_rank,
                "effective_gear": decision.gear,
                "effective_effort": last_effective_effort,
                "escalation_hops": escalation_hops,
                "escalation_reasons": escalation_reasons,
                "frozen_tools_hash": FROZEN_TOOLS_HASH,
            },
            "verification_gate": {
                "steps_consumed": steps_consumed,
                "blocked_tool_attempts": blocked_tool_attempts,
                "state_breadcrumbs_emitted": state_breadcrumbs_emitted,
                "elapsed_seconds": round(elapsed_ms / 1000.0, 3),
            },
            "telemetry": final_telemetry,
        }
        if prewarm_result:
            envelope["anchor_prewarm"] = prewarm_result
        return envelope
    except Exception as exc:
        tracker.finish_task(task_id, ok=False, error=str(exc))
        if audit_logger is not None:
            audit_logger.record(
                category="FAULT",
                event_type="dispatch_unhandled_exception",
                channel=cur_model,
                task_id=task_id,
                summary=f"[{cur_model}] 子代理调度器异常终止: {type(exc).__name__}: {str(exc)[:140]}",
                details={
                    "initial_model": init_spec.canonical_id,
                    "current_model": cur_model,
                    "error_type": type(exc).__name__,
                    "error": str(exc)[:300],
                },
            )
        if on_state_change_cb:
            on_state_change_cb()
        raise
