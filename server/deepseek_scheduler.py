#!/usr/bin/env python3
"""
DeepSeek-V4.1-Flash (`deepseek-flash`) Prefix-Cache Scheduler, Quantized Gearbox (G0-G3),
and Master-Worker Sub-Agent Runner for Antigravity CC Switch Router Plugin (v1.3.0).

Implements:
1. Four-Layer Frozen Prompt Layout (Layer 0 Canonical Tools + Gear, Layer 1 Static Charter,
   Layer 2 Cold-to-Hot Stratified Corpus Snapshot with git-HEAD dirty-file extraction &
   295,936-pixel ViT floor validation, Layer 3 Ephemeral Ticket Tail + Dirty Overrides).
2. Two-Phase `Anchor-Then-Burst` Cold-Prefix Pre-Warming Fence & Relay Key-Pool Jitter Detector.
3. Quantized 4-Gear Router (`G0`..`G3`) with Multi-Step `4.0816x` Break-Even Law & Dual Wire
   Dialect (`openai_compat` string tiers vs `vllm_native` integer 1-100 effort) + graceful
   gateway fallback.
4. Master-Worker Sub-Agent Execution Loop with:
   - Runner-side `tool_allowlist` enforcement (keeping Layer 0 tools frozen),
   - Lossless `role="tool"` tail supervisor convergence at `max_react_steps - 2` (avoiding
     accidental `encoding.py` `drop_thinking` scratchpad wipe),
   - Optional mid-turn `role="system"` explicit thinking GC on phase transitions,
   - Consecutive identical error circuit breaker with automatic `G2 -> G3` escalation,
   - UTC off-peak 50% discount window detection,
   - Compact Result Envelope + KV Cache Health Telemetry.
"""

import base64
import concurrent.futures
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
import uuid
from typing import Any, Callable, Dict, List, Literal, Optional, Sequence, Tuple

# ---------------------------------------------------------------------------
# Constants & Pricing / Architecture Thresholds (DeepSeek-V4.1-Flash 1017)
# ---------------------------------------------------------------------------

VIT_MIN_PIXELS = 295_936  # ~544x544 ViT feature floor for DeepSeek-V4.1-Flash
TOKEN_BLOCK_ALIGN_CHARS = 256  # ~64 tokens alignment block boundary
PREWARM_DEFAULT_MIN_TOKENS = 4_096  # Auto-anchor threshold before multi-worker burst

# Peak pricing (USD per 1M tokens); off-peak is exact 50% across all 3 components,
# preserving the invariant break-even ratio: 1.20 / (0.30 - 0.006) = 4.08163265...
PEAK_CACHE_HIT_PER_1M = 0.006
PEAK_CACHE_MISS_PER_1M = 0.300
PEAK_OUTPUT_PER_1M = 1.200
CACHE_BREAK_MULTIPLIER = PEAK_OUTPUT_PER_1M / (PEAK_CACHE_MISS_PER_1M - PEAK_CACHE_HIT_PER_1M)

COLD_DOC_AND_HEADER_EXTS = {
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
    ".toml",
    ".yaml",
    ".yml",
    ".json",
    ".lock",
}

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

# Layer 1 Static Worker Charter: strictly invariant (no timestamps, no task IDs, no dynamic lists)
LAYER1_WORKER_CHARTER = (
    "You are a deterministic engineering sub-agent worker operating under a strict Master-Worker "
    "dispatch contract.\n"
    "Rules:\n"
    "1. Treat the system context and frozen corpus snapshot above as authoritative read-only ground truth; "
    "if `[LIVE_WORKING_TREE_OVERRIDES]` are present in the user ticket, those overrides supersede the "
    "corresponding baseline files in the frozen snapshot.\n"
    "2. Invoke only tools permitted by the ticket's `[TOOL_ALLOWLIST]` constraint. Keep tool arguments "
    "minimal, deterministic, and strictly inside the workspace.\n"
    "3. Cite exact relative file paths and 1-based line ranges (`path/to/file:L10-L25`) for every claim.\n"
    "4. When generating a code fix, submit the unified diff via `propose_patch` if permitted, and conclude "
    "with a concise, high-density engineering summary without conversational filler."
)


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
# UTC Billing Window & Cost Telemetry Helpers
# ---------------------------------------------------------------------------

def inspect_billing_window(utc_now: Optional[datetime.datetime] = None) -> Dict[str, Any]:
    """
    DeepSeek official peak hours (UTC):
      Monday-Friday 01:00-04:00 UTC (09:00-12:00 BJT) and 06:00-10:00 UTC (14:00-18:00 BJT).
    All other weekday hours (incl. 12:00-14:00 BJT lunch & 18:00-09:00 BJT night) and weekends
    enjoy 50% off-peak pricing.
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

    # Support both DeepSeek native fields and OpenAI prompt_tokens_details.cached_tokens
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

    factor = billing["discount_factor"]
    est_cost = (
        (hit_tokens / 1_000_000.0) * (PEAK_CACHE_HIT_PER_1M * factor)
        + (miss_tokens / 1_000_000.0) * (PEAK_CACHE_MISS_PER_1M * factor)
        + (completion_tokens / 1_000_000.0) * (PEAK_OUTPUT_PER_1M * factor)
    )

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
        "total_tokens": total_tokens,
        "estimated_cost_usd": round(est_cost, 6),
        "billing_window": billing["window"],
        "is_offpeak": billing["is_offpeak"],
        "gateway_stripped_reasoning": gateway_stripped_reasoning,
    }


# ---------------------------------------------------------------------------
# Quantized 4-Gear Router (G0-G3) & Dual Wire-Dialect Serializer
# ---------------------------------------------------------------------------

GearCode = Literal["G0", "G1", "G2", "G3"]
WireDialect = Literal["openai_compat", "vllm_native"]


@dataclass
class TaskProfile:
    prefix_tokens: int = 0
    requires_reasoning: bool = True
    complexity: Literal["trivial", "standard", "hard"] = "standard"
    retry_count: int = 0
    expected_react_steps: int = 1
    per_step_cot_saving_tokens: int = 2500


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
        "max_tokens": 16_384,
    },
    "G1": {
        "pool_tag": "G1_SHORT_FAST",
        "thinking": True,
        "effort_int": 25,
        "effort_str": "low",
        "temperature": 1.0,
        "top_p": 0.95,
        "max_tokens": 65_536,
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
        "max_tokens": 131_072,
    },
}


def route_reasoning_gear(
    task: TaskProfile,
    explicit_gear: Optional[str] = None,
) -> GearDecision:
    """
    Quantized 4-Gear Router incorporating the multi-step `4.0816x` break-even equation:
      L_prefix > 4.0816 * E[K] * delta_T_cot_per_step
    """
    steps = max(1, int(task.expected_react_steps or 1))
    per_step_save = max(0, int(task.per_step_cot_saving_tokens or 0))
    lifecycle_saving = steps * per_step_save
    threshold = int(round(CACHE_BREAK_MULTIPLIER * lifecycle_saving))

    if explicit_gear and explicit_gear.upper() in GEAR_PRESETS:
        g_code: GearCode = explicit_gear.upper()  # type: ignore[assignment]
        p = GEAR_PRESETS[g_code]
        pool_tag = (
            "G2_SHARED_LOCKED"
            if (g_code == "G2" and task.prefix_tokens > threshold)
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
            lifecycle_cot_saving_tokens=lifecycle_saving,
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
            lifecycle_cot_saving_tokens=lifecycle_saving,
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
            lifecycle_cot_saving_tokens=lifecycle_saving,
            reason=(
                f"Escalated due to retry_count={task.retry_count}"
                if task.retry_count >= 1
                else "Hard complexity root-cause task -> G3 max effort"
            ),
        )

    # 3. Multi-step 4.08x Cache Defense Law: lock to G2 when shared prefix > threshold
    if task.prefix_tokens > threshold:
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
            lifecycle_cot_saving_tokens=lifecycle_saving,
            reason=(
                f"4.08x cache defense: prefix_tokens ({task.prefix_tokens}) > "
                f"threshold ({threshold} = 4.08x * {steps} steps * {per_step_save} CoT) -> locked to G2"
            ),
        )

    # 4. Short-prefix trivial task -> G1 fast low-CoT tier
    if task.complexity == "trivial":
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
            lifecycle_cot_saving_tokens=lifecycle_saving,
            reason=f"Short prefix ({task.prefix_tokens} <= {threshold}) trivial task -> G1 low effort",
        )

    p = GEAR_PRESETS["G2"]
    return GearDecision(
        gear="G2",
        pool_tag="G2_STANDARD",
        thinking=True,
        effort_int=75,
        effort_str="high",
        temperature=p["temperature"],
        top_p=p["top_p"],
        recommended_max_tokens=p["max_tokens"],
        cache_break_threshold_tokens=threshold,
        lifecycle_cot_saving_tokens=lifecycle_saving,
        reason="Standard engineering workload -> G2 high effort",
    )


def apply_gear_to_payload(
    payload: Dict[str, Any],
    decision: GearDecision,
    model_id: str,
    wire_dialect: str = "openai_compat",
    explicit_max_tokens: Optional[int] = None,
) -> Dict[str, Any]:
    """
    Injects sampling guardrails (`temperature=1.0`, `top_p=0.95|1.0`), `max_tokens`, and
    dialect-appropriate `thinking` / `reasoning_effort` fields without breaking OpenAI gateways.
    """
    out = dict(payload)
    is_deepseek = "deepseek" in (model_id or "").lower()
    target_max = int(explicit_max_tokens or decision.recommended_max_tokens)
    out["max_tokens"] = target_max

    if is_deepseek:
        out["temperature"] = decision.temperature
        out["top_p"] = decision.top_p

    if wire_dialect == "vllm_native":
        # Self-hosted vLLM / SGLang encoding.py native integer effort
        if decision.thinking and decision.effort_int is not None:
            out["reasoning_effort"] = decision.effort_int
            out["chat_template_kwargs"] = {
                "thinking": True,
                "reasoning_effort": decision.effort_int,
            }
        else:
            out["chat_template_kwargs"] = {"thinking": False}
    else:
        # Official DeepSeek HTTP API & CC Switch / OpenAI-compatible gateways
        if is_deepseek:
            out["thinking"] = {"type": "enabled" if decision.thinking else "disabled"}
            if decision.thinking:
                out["reasoning_effort"] = decision.effort_str
        else:
            # Generic OpenAI o-series / GPT-5+ compatibility on CC Switch
            if decision.thinking:
                out["reasoning_effort"] = "high" if decision.effort_str == "max" else decision.effort_str
    return out


def post_chat_with_wire_fallback(
    http_json_fn: Callable[[str, str, Optional[Dict[str, Any]], float], Tuple[int, Any]],
    base_url: str,
    payload: Dict[str, Any],
    timeout: float = 180.0,
) -> Tuple[int, Any, List[str]]:
    """
    Sends `/chat/completions` and gracefully adapts if a strict intermediate proxy rejects
    extended parameters (`thinking`, `reasoning_effort="max"`, or large `max_tokens`).
    """
    adaptations: List[str] = []
    cur = dict(payload)
    url = f"{base_url}/chat/completions"

    status, data = http_json_fn("POST", url, cur, timeout)
    if 200 <= status < 300 or status != 400:
        return status, data, adaptations

    err_text = json.dumps(data, ensure_ascii=False).lower() if isinstance(data, dict) else str(data).lower()

    # Step 1 fallback: strict OpenAI validators may reject `"max"` enum or `"thinking"` dict
    mutated = False
    if "thinking" in cur and ("thinking" in err_text or "unknown" in err_text or "extra" in err_text or "unrecognized" in err_text):
        cur.pop("thinking", None)
        adaptations.append("stripped_unsupported_thinking_field")
        mutated = True
    if cur.get("reasoning_effort") == "max" and ("reasoning_effort" in err_text or "enum" in err_text or "max" in err_text):
        cur["reasoning_effort"] = "high"
        adaptations.append("mapped_reasoning_effort_max_to_high")
        mutated = True
    elif "reasoning_effort" in cur and ("reasoning_effort" in err_text and ("unknown" in err_text or "unrecognized" in err_text)):
        cur.pop("reasoning_effort", None)
        adaptations.append("stripped_unsupported_reasoning_effort")
        mutated = True

    if mutated:
        status, data = http_json_fn("POST", url, cur, timeout)
        if 200 <= status < 300 or status != 400:
            return status, data, adaptations
        err_text = json.dumps(data, ensure_ascii=False).lower() if isinstance(data, dict) else str(data).lower()

    # Step 2 fallback: clamp large `max_tokens` if upstream proxy enforces 32K / 16K / 8K ceiling
    if "max_tokens" in err_text or "maximum" in err_text or "limit" in err_text:
        for cap in (32_768, 16_384, 8_192):
            if int(cur.get("max_tokens") or 0) > cap:
                cur["max_tokens"] = cap
                adaptations.append(f"clamped_max_tokens_to_{cap}")
                status, data = http_json_fn("POST", url, cur, timeout)
                if 200 <= status < 300 or status != 400:
                    return status, data, adaptations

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
# Layer 2 Cold-to-Hot Stratified Frozen Corpus Snapshot Manager
# ---------------------------------------------------------------------------

class CorpusSnapshotManager:
    """
    Maintains Layer 2 Frozen Corpus Snapshots with:
    1. Cold-to-Hot file tiering (`TIER_0_COLD` docs/headers/specs -> `TIER_1_WARM` clean code).
    2. Git dirty-file isolation: modified files keep their clean `HEAD` content in `Layer 2`
       (preserving the 100K+ frozen prefix hash across active edits!) while live working-tree
       contents are extracted into `Layer 3` `[LIVE_WORKING_TREE_OVERRIDES]`.
    3. 64-token chunk boundary padding & ViT `min_pixels = 295,936` multimodal audit.
    4. Two-phase `Anchor-Then-Burst` pre-warm tracking & relay key-pool cache jitter detection.
    """

    def __init__(
        self,
        ignored_dirs: Sequence[str],
        is_sensitive_fn: Callable[[str], bool],
    ) -> None:
        self._ignored_dirs = set(ignored_dirs)
        self._is_sensitive = is_sensitive_fn
        self._lock = threading.Lock()
        self._snapshots: Dict[str, Dict[str, Any]] = {}
        self._pool_locks: Dict[str, threading.Lock] = {}

    def _detect_git_dirty_files(self, workspace_root: str) -> Tuple[set, set]:
        """Returns `(tracked_dirty_relpaths, untracked_relpaths)` using POSIX slashes."""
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
        low = posix_rel.lower()
        ext = os.path.splitext(low)[1]
        base = os.path.basename(low)
        if ext in COLD_DOC_AND_HEADER_EXTS or base.startswith(("readme", "license", "architecture", "spec")):
            return 0  # TIER_0_COLD
        return 1  # TIER_1_WARM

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

        candidate_files: List[Tuple[str, str]] = []  # (posix_rel, abs_path)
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

        # Deduplicate and stratify: TIER_0_COLD first, then TIER_1_WARM, lexicographical inside each tier
        dedup: Dict[str, str] = {}
        for rel, fp in candidate_files:
            dedup[rel] = fp

        stratified = sorted(dedup.items(), key=lambda item: (self._classify_tier(item[0]), item[0]))

        tier0_files: List[str] = []
        tier1_files: List[str] = []
        dirty_override_map: Dict[str, str] = {}
        frozen_blocks: List[str] = [
            "<FROZEN_CORPUS_SNAPSHOT>",
            "# Stratified Layer-2 Frozen Corpus (Tier 0 Cold Specs/Headers -> Tier 1 Clean Modules)",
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
                # Dirty file handling (Pitfall #5 Fix):
                # Keep clean HEAD baseline in Layer 2 if available so frozen hash never shifts on edits;
                # store live working-tree version in Layer 3 dirty_override_map!
                dirty_override_map[rel] = live_text
                head_baseline = self._read_git_head_version(root_real, rel) if rel not in git_untracked else None
                if head_baseline is None:
                    continue
                frozen_content = head_baseline[:max_single_file_chars]
            else:
                frozen_content = live_text

            entry_block = (
                f"\n## [TIER_{tier}_{'COLD' if tier == 0 else 'WARM'}] {rel}\n"
                f"```\n{frozen_content}\n```"
            )
            if used_chars + len(entry_block) > max_total_chars:
                break
            frozen_blocks.append(entry_block)
            used_chars += len(entry_block)
            if tier == 0:
                tier0_files.append(rel)
            else:
                tier1_files.append(rel)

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

        # Native multimodal image audit & deterministic locked order (`min_pixels = 295,936`)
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
                    f"Image area ({w}x{h} = {pixels} px) is below DeepSeek-V4.1-Flash ViT floor "
                    f"({VIT_MIN_PIXELS} px, ~544x544); upscale to avoid visual feature degradation."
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

        record: Dict[str, Any] = {
            "corpus_snapshot_id": snapshot_id,
            "workspace_dir": root_real,
            "created_at": time.time(),
            "frozen_layer2_hash": f"sha256:{layer2_hash}",
            "frozen_tools_hash": FROZEN_TOOLS_HASH,
            "estimated_prefix_tokens": est_tokens,
            "frozen_char_length": len(raw_layer2),
            "tier0_cold_count": len(tier0_files),
            "tier1_warm_count": len(tier1_files),
            "tier0_cold_files": tier0_files,
            "tier1_warm_files": tier1_files,
            "dirty_override_files": sorted(dirty_override_map.keys()),
            "image_count": len(frozen_image_parts),
            "image_audit": image_audit,
            "_raw_layer2_text": raw_layer2,
            "_frozen_image_parts": frozen_image_parts,
            "_dirty_override_map": dirty_override_map,
            "_scoped_mode": bool(include_paths or file_globs),
            "_included_relpaths": sorted(dedup.keys()),
            "prewarmed_gears": {},  # gear -> prewarm telemetry
            "pool_telemetry_history": [],  # recent hit ratios for relay jitter detection
            "relay_pool_jitter_warning": False,
        }

        with self._lock:
            existing = self._snapshots.get(snapshot_id)
            if existing:
                # Preserve prewarm history if identical hash was already anchored!
                record["prewarmed_gears"] = existing.get("prewarmed_gears", {})
                record["pool_telemetry_history"] = existing.get("pool_telemetry_history", [])
                record["relay_pool_jitter_warning"] = existing.get("relay_pool_jitter_warning", False)
            self._snapshots[snapshot_id] = record
            self._pool_locks.setdefault(snapshot_id, threading.Lock())

        return self.public_view(record)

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
            return n

    def list_public(self) -> List[Dict[str, Any]]:
        with self._lock:
            items = sorted(self._snapshots.values(), key=lambda x: float(x.get("created_at") or 0), reverse=True)
            return [self.public_view(r) for r in items]

    @staticmethod
    def public_view(record: Dict[str, Any]) -> Dict[str, Any]:
        return {k: v for k, v in record.items() if not k.startswith("_")}

    def refresh_live_dirty_overrides(self, record: Dict[str, Any], extra_dirty: Optional[List[str]] = None) -> Dict[str, str]:
        """Refreshes live working-tree file contents for Layer 3 overrides without touching Layer 2!"""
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
    ) -> List[Dict[str, Any]]:
        """
        Constructs the strict 4-Layer aligned `messages` list:
          messages[0] (system): Layer 1 Static Charter (+ Layer 2 Stratified Frozen Text Snapshot)
          messages[1] (user)  : (Layer 2 Frozen Images in locked order +) Layer 3 Dynamic Ticket Tail
        """
        if not record:
            return [
                {"role": "system", "content": LAYER1_WORKER_CHARTER},
                {"role": "user", "content": layer3_ticket_text},
            ]

        frozen_sys = LAYER1_WORKER_CHARTER + "\n\n" + record["_raw_layer2_text"]
        tail_parts: List[str] = []

        if include_dirty_overrides:
            overrides = self.refresh_live_dirty_overrides(record, extra_dirty=extra_dirty_files)
            if overrides:
                ov_lines = ["[LIVE_WORKING_TREE_OVERRIDES (Supersedes baseline files in FROZEN_CORPUS_SNAPSHOT)]"]
                for rel, txt in overrides.items():
                    ov_lines.append(f"\n### Override: {rel}\n```\n{txt}\n```")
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

    def record_pool_hit_telemetry(self, snapshot_id: str, gear: str, kv_tel: Dict[str, Any]) -> bool:
        """
        Tracks KV cache hit ratios on prewarmed pools and detects third-party relay key-pool
        round-robin jitter (Pitfall #3b: prewarmed pool suddenly dropping below 50% hit ratio).
        """
        if not kv_tel.get("cache_reported"):
            return False
        with self._lock:
            rec = self._snapshots.get(snapshot_id)
            if not rec:
                return False
            prewarmed = gear in (rec.get("prewarmed_gears") or {})
            hist: List[Dict[str, Any]] = rec.setdefault("pool_telemetry_history", [])
            ratio = float(kv_tel.get("cache_hit_ratio") or 0.0)
            hist.append({
                "ts": time.time(),
                "gear": gear,
                "cache_hit_ratio": ratio,
                "hit_tokens": kv_tel.get("prompt_cache_hit_tokens", 0),
                "miss_tokens": kv_tel.get("prompt_cache_miss_tokens", 0),
            })
            if len(hist) > 30:
                del hist[:-30]

            same_gear_hist = [h["cache_hit_ratio"] for h in hist if h.get("gear") == gear]
            jitter = False
            if (prewarmed and ratio < 0.50 and int(kv_tel.get("prompt_tokens") or 0) >= 2048) or (
                len(same_gear_hist) >= 2 and max(same_gear_hist[:-1]) >= 0.75 and ratio < 0.50
            ):
                jitter = True
                rec["relay_pool_jitter_warning"] = True
            return jitter

    def ensure_anchor_prewarmed(
        self,
        snapshot_id: str,
        model: str,
        decision: GearDecision,
        wire_dialect: str,
        base_url: str,
        http_json_fn: Callable[[str, str, Optional[Dict[str, Any]], float], Tuple[int, Any]],
        include_frozen_tools: bool = True,
        force: bool = False,
        settle_delay_s: float = 0.8,
    ) -> Dict[str, Any]:
        """
        Two-Phase `Anchor-Then-Burst` Cold-Prefix Fence:
        Acquires a per-snapshot lock so concurrent workers never stampede a cold prefix.
        Fires 1 minimal anchor request (`Layer 0~2` + `"Reply READY."`, `max_tokens=1`) and waits
        for KV disk persistence before releasing burst workers.
        """
        rec = self.get_internal(snapshot_id)
        if not rec:
            raise KeyError(f"Unknown corpus_snapshot_id: {snapshot_id}")

        pool_key = f"{model}:{decision.gear}:{'tools' if include_frozen_tools else 'notools'}"
        with self._lock:
            p_lock = self._pool_locks.setdefault(snapshot_id, threading.Lock())

        with p_lock:
            existing = (rec.get("prewarmed_gears") or {}).get(pool_key)
            if existing and not force:
                return {"already_prewarmed": True, "pool_key": pool_key, **existing}

            anchor_msgs = self.build_layered_messages(
                rec,
                layer3_ticket_text="Reply READY.",
                include_dirty_overrides=False,
            )
            base_payload: Dict[str, Any] = {
                "model": model,
                "messages": anchor_msgs,
                "stream": False,
            }
            if include_frozen_tools:
                base_payload["tools"] = FROZEN_WORKER_TOOLS
                base_payload["tool_choice"] = "none"

            wire_payload = apply_gear_to_payload(
                base_payload,
                decision=decision,
                model_id=model,
                wire_dialect=wire_dialect,
                explicit_max_tokens=1,
            )

            t0 = time.time()
            status, data, adaptations = post_chat_with_wire_fallback(
                http_json_fn, base_url, wire_payload, timeout=120.0
            )
            # Some relays enforce min max_tokens >= 16
            if status == 400:
                wire_payload["max_tokens"] = 16
                adaptations.append("anchor_bumped_max_tokens_to_16")
                status, data, extra_ad = post_chat_with_wire_fallback(
                    http_json_fn, base_url, wire_payload, timeout=120.0
                )
                adaptations.extend(extra_ad)

            elapsed_s = round(time.time() - t0, 2)
            ok = 200 <= status < 300
            usage = data.get("usage") if isinstance(data, dict) else None
            kv_tel = extract_kv_telemetry(usage, expected_shared_cache=False)

            # Give upstream disk KV cache a brief settle window on cold miss
            if ok and kv_tel["prompt_cache_miss_tokens"] > 1024 and settle_delay_s > 0:
                time.sleep(settle_delay_s)

            anchor_info = {
                "ok": ok,
                "status": status,
                "model": model,
                "gear": decision.gear,
                "elapsed_seconds": elapsed_s,
                "anchored_at": time.time(),
                "telemetry": kv_tel,
                "wire_adaptations": adaptations,
            }
            if ok:
                with self._lock:
                    rec.setdefault("prewarmed_gears", {})[pool_key] = anchor_info
            return {"already_prewarmed": False, "pool_key": pool_key, **anchor_info}


# ---------------------------------------------------------------------------
# Master-Worker Sub-Agent Execution Engine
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
) -> Tuple[str, str, Optional[str], Optional[str], Optional[str]]:
    """
    Executes one of the 5 `FROZEN_WORKER_TOOLS` inside the workspace sandbox.
    Returns: `(tool_output, step_label, file_uri, evidence_anchor, saved_patch_path)`
    """
    if fn_name in ("list_directory", "search_code", "read_file"):
        out, label, uri = base_exec_explorer_fn(workspace_root, fn_name, fn_args)
        anchor = None
        if fn_name == "read_file" and not out.startswith(("Error:", "Access denied:")):
            rel = str(fn_args.get("path") or "").replace("\\", "/")
            s_line = max(1, int(fn_args.get("start_line") or 1))
            e_line = max(s_line, int(fn_args.get("end_line") or (s_line + 199)))
            anchor = f"{rel}:L{s_line}-L{e_line}"
        return out, label, uri, anchor, None

    if fn_name == "git_diff_status":
        mode = str(fn_args.get("mode") or "status")
        rel = str(fn_args.get("path") or ".").strip()
        root_real = os.path.realpath(workspace_root)
        target = os.path.realpath(os.path.join(root_real, rel))
        if os.path.commonpath([root_real, target]) != root_real:
            return "Error: path outside workspace root.", f"拦截越界 git 查询: {rel}", None, None, None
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
            return (git_out[:24_000] if git_out else "(clean / no output)"), f"Git {mode}: {rel}", None, None, None
        except Exception as exc:
            return f"Error running git {mode}: {exc}", f"Git {mode} 失败", None, None, None

    if fn_name == "propose_patch":
        target_file = str(fn_args.get("target_file") or "").replace("\\", "/").strip()
        diff_text = str(fn_args.get("unified_diff") or "").strip()
        summary = str(fn_args.get("summary") or "").strip()
        if not target_file or not diff_text:
            return "Error: Both 'target_file' and 'unified_diff' are required.", "补丁参数缺失", None, None, None
        out_dir = patch_output_dir or os.path.join(tempfile.gettempdir(), "antigravity_ccswitch_patches")
        os.makedirs(out_dir, exist_ok=True)
        patch_path = os.path.join(out_dir, f"{task_id}.patch")
        header_comment = f"# Summary: {summary}\n# Target: {target_file}\n" if summary else ""
        with open(patch_path, "w", encoding="utf-8") as f:
            f.write(header_comment + diff_text + "\n")
        has_hunks = "@@" in diff_text
        uri = pathlib.Path(os.path.abspath(patch_path)).as_uri()
        msg = (
            f"Candidate patch saved to {patch_path} ({len(diff_text.splitlines())} lines, "
            f"valid_unified_hunks={has_hunks})."
        )
        return msg, f"生成候选补丁: {target_file}", uri, target_file, patch_path

    return f"Error: unknown tool '{fn_name}'.", f"未知工具: {fn_name}", None, None, None


def run_master_worker_ticket(
    *,
    base_url: str,
    workspace_dir: str,
    objective: str,
    http_json_fn: Callable[[str, str, Optional[Dict[str, Any]], float], Tuple[int, Any]],
    pick_online_model_fn: Callable[[str, Optional[str]], Optional[str]],
    base_exec_explorer_fn: Callable[[str, str, Dict[str, Any]], Tuple[str, str, Optional[str]]],
    corpus_mgr: CorpusSnapshotManager,
    tracker: Any,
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
    verification_phase_prompt: Optional[str] = None,
    max_react_steps: int = 12,
    max_output_tokens: Optional[int] = None,
    schedule_policy: str = "REALTIME",
    auto_prewarm: bool = True,
    auto_escalate_on_stall: bool = True,
    group_label: Optional[str] = None,
) -> Dict[str, Any]:
    """
    Executes a single Master-Worker Sub-Agent Dispatch Envelope and returns a stripped,
    high-density Result Envelope with full KV cache & reasoning telemetry.
    """
    billing_now = inspect_billing_window()
    if schedule_policy == "OFFPEAK_DEFER_IF_PEAK" and not billing_now["is_offpeak"]:
        return {
            "status": "DEFERRED_PEAK",
            "schedule_policy": schedule_policy,
            "billing_window": billing_now,
            "executive_summary": (
                f"当前处于 DeepSeek UTC 高峰计费时段 ({billing_now['utc_iso']})，"
                f"距离下一段五折闲时窗口还有约 {billing_now['minutes_until_offpeak']} 分钟；"
                "工单已按 OFFPEAK_DEFER_IF_PEAK 策略暂缓执行。"
            ),
        }

    snapshot_rec = corpus_mgr.get_internal(corpus_snapshot_id) if corpus_snapshot_id else None
    if corpus_snapshot_id and not snapshot_rec:
        return {
            "ok": False,
            "status": "FAIL",
            "error": f"corpus_snapshot_id '{corpus_snapshot_id}' not found. Build it via ccswitch_corpus_snapshot first.",
        }

    prefix_tokens = int(snapshot_rec["estimated_prefix_tokens"]) if snapshot_rec else 512
    max_steps = max(2, min(24, int(max_react_steps or 12)))
    allowed_tools = list(tool_allowlist) if tool_allowlist is not None else [
        "list_directory",
        "search_code",
        "read_file",
        "git_diff_status",
        "propose_patch",
    ]

    profile = TaskProfile(
        prefix_tokens=prefix_tokens,
        requires_reasoning=requires_reasoning,
        complexity=complexity,
        retry_count=0,
        expected_react_steps=max(2, max_steps // 2),
        per_step_cot_saving_tokens=2500,
    )
    decision = route_reasoning_gear(profile, explicit_gear=explicit_gear)

    model = explicit_model or default_model or "deepseek-flash"
    task_id = tracker.start_task(
        kind="subagent",
        title=objective,
        requested_model=model,
        workspace_dir=workspace_dir,
        group_label=group_label or f"子代理工单 · {decision.gear}",
        permission_mode=f"{decision.gear} ({decision.effort_str})",
    )
    tracker.update_task(
        task_id,
        gear=decision.gear,
        pool_tag=decision.pool_tag,
        corpus_snapshot_id=corpus_snapshot_id or "",
    )

    if not os.path.isdir(workspace_dir):
        err = f"workspace_dir does not exist: {workspace_dir}"
        tracker.finish_task(task_id, ok=False, error=err)
        return {"ok": False, "task_id": task_id, "status": "FAIL", "error": err}

    # Optional Anchor-Then-Burst Pre-Warm Fence when bound to a large frozen snapshot
    prewarm_result: Optional[Dict[str, Any]] = None
    if snapshot_rec and auto_prewarm and prefix_tokens >= PREWARM_DEFAULT_MIN_TOKENS:
        tracker.add_step(
            task_id,
            f"预热栅栏检查: 快照 {corpus_snapshot_id} ({decision.gear})",
            current_action=f"正在检查/预热 {corpus_snapshot_id} 磁盘 KV 缓存锚点...",
        )
        prewarm_result = corpus_mgr.ensure_anchor_prewarmed(
            snapshot_id=corpus_snapshot_id,  # type: ignore[arg-type]
            model=model,
            decision=decision,
            wire_dialect=wire_dialect,
            base_url=base_url,
            http_json_fn=http_json_fn,
            include_frozen_tools=True,
        )

    def _build_layer3_ticket(cur_decision: GearDecision, escalation_note: str = "") -> str:
        sections = [
            "[DISPATCH_TICKET]",
            f"Objective: {objective.strip()}",
            f"[TOOL_ALLOWLIST]: {', '.join(allowed_tools) if allowed_tools else '(none - answer directly)'}",
            f"[REASONING_GEAR]: {cur_decision.gear} ({cur_decision.pool_tag})",
        ]
        if entry_hints:
            sections.append("Entry Hints:\n" + "\n".join(f"- {h}" for h in entry_hints))
        if acceptance_criteria:
            sections.append("Acceptance Criteria:\n" + "\n".join(f"- {c}" for c in acceptance_criteria))
        if escalation_note:
            sections.append(f"[ESCALATION_CONTEXT]: {escalation_note}")
        return "\n\n".join(sections)

    t0 = time.time()
    fallback_from: str = ""
    escalated_from: str = ""

    agg_hit_tokens = 0
    agg_miss_tokens = 0
    agg_prompt_tokens = 0
    agg_output_tokens = 0
    agg_reasoning_tokens = 0
    any_cache_reported = False
    any_stripped_reasoning = False
    any_relay_jitter = False
    all_wire_adaptations: List[str] = []

    blocked_tool_attempts = 0
    circuit_breaker_tripped = False
    saved_patch_path: Optional[str] = None
    evidence_anchors: List[str] = []
    steps_consumed = 0

    def _execute_attempt(cur_decision: GearDecision, escalation_note: str = "") -> Tuple[str, str, bool]:
        """Returns `(attempt_status, final_text, should_escalate_to_g3)`"""
        nonlocal model, fallback_from, agg_hit_tokens, agg_miss_tokens, agg_prompt_tokens
        nonlocal agg_output_tokens, agg_reasoning_tokens, any_cache_reported, any_stripped_reasoning
        nonlocal any_relay_jitter, blocked_tool_attempts, circuit_breaker_tripped
        nonlocal saved_patch_path, steps_consumed

        messages = corpus_mgr.build_layered_messages(
            snapshot_rec,
            layer3_ticket_text=_build_layer3_ticket(cur_decision, escalation_note=escalation_note),
            include_dirty_overrides=True,
            extra_dirty_files=dirty_files,
        )

        last_fault_sig: Optional[str] = None
        consecutive_faults = 0
        phase_gc_done = False

        for step in range(1, max_steps + 1):
            steps_consumed += 1
            tracker.update_task(
                task_id,
                gear=cur_decision.gear,
                pool_tag=cur_decision.pool_tag,
                current_action=f"[{cur_decision.gear}] 第 {step}/{max_steps} 轮：{model} 正在推理...",
            )

            base_payload: Dict[str, Any] = {
                "model": model,
                "messages": messages,
                "tools": FROZEN_WORKER_TOOLS,
                "tool_choice": "auto",
                "stream": False,
            }
            wire_payload = apply_gear_to_payload(
                base_payload,
                decision=cur_decision,
                model_id=model,
                wire_dialect=wire_dialect,
                explicit_max_tokens=max_output_tokens,
            )

            status, data, adaptations = post_chat_with_wire_fallback(
                http_json_fn, base_url, wire_payload, timeout=180.0
            )
            for ad in adaptations:
                if ad not in all_wire_adaptations:
                    all_wire_adaptations.append(ad)

            # Automatic 503 channel fallback on turn 1 when model wasn't hard-locked
            if not (200 <= status < 300) and step == 1 and not explicit_model and status in (502, 503, 504):
                alt = pick_online_model_fn(base_url, model)
                if alt:
                    fallback_from = model
                    model = alt
                    tracker.update_task(
                        task_id,
                        requested_model=model,
                        fallback_from=fallback_from,
                        current_action=f"默认通道 503，已回退至 {model}...",
                    )
                    wire_payload["model"] = model
                    status, data, extra_ad = post_chat_with_wire_fallback(
                        http_json_fn, base_url, wire_payload, timeout=180.0
                    )
                    for ad in extra_ad:
                        if ad not in all_wire_adaptations:
                            all_wire_adaptations.append(ad)

            if not (200 <= status < 300):
                err_str = json.dumps(data, ensure_ascii=False) if isinstance(data, dict) else str(data)
                return "HTTP_ERROR", f"Upstream HTTP {status}: {err_str}", False

            choices = (data.get("choices") or []) if isinstance(data, dict) else []
            if not choices:
                return "EMPTY_ERROR", "Upstream returned empty choices.", False

            msg = choices[0].get("message") or {}
            finish_reason = choices[0].get("finish_reason") or ""
            raw_reasoning = msg.get("reasoning_content")
            if raw_reasoning is None and "reasoning" in msg:
                raw_reasoning = msg.get("reasoning")

            usage_obj = data.get("usage") if isinstance(data, dict) else None
            c_det = (usage_obj or {}).get("completion_tokens_details") or {}
            step_r_toks = int(c_det.get("reasoning_tokens") or (usage_obj or {}).get("reasoning_tokens") or 0)
            stripped_here = bool(step_r_toks > 0 and not raw_reasoning)
            if stripped_here:
                any_stripped_reasoning = True

            step_kv = extract_kv_telemetry(
                usage_obj,
                gateway_stripped_reasoning=stripped_here,
                expected_shared_cache=bool(snapshot_rec and step > 1),
            )
            if step_kv["cache_reported"]:
                any_cache_reported = True
            agg_hit_tokens += step_kv["prompt_cache_hit_tokens"]
            agg_miss_tokens += step_kv["prompt_cache_miss_tokens"]
            agg_prompt_tokens += step_kv["prompt_tokens"]
            agg_output_tokens += step_kv["total_output_tokens"]
            agg_reasoning_tokens += step_kv["reasoning_tokens"]

            if snapshot_rec and corpus_snapshot_id:
                jitter = corpus_mgr.record_pool_hit_telemetry(corpus_snapshot_id, cur_decision.gear, step_kv)
                if jitter:
                    any_relay_jitter = True

            actual_m = str(data.get("model") or model) if isinstance(data, dict) else model
            live_usage_snap = {
                "prompt_tokens": agg_prompt_tokens,
                "completion_tokens": agg_output_tokens,
                "total_tokens": agg_prompt_tokens + agg_output_tokens,
                "prompt_cache_hit_tokens": agg_hit_tokens,
                "prompt_cache_miss_tokens": agg_miss_tokens,
                "completion_tokens_details": {"reasoning_tokens": agg_reasoning_tokens},
            }
            tracker.update_task(
                task_id,
                actual_model=actual_m,
                usage=live_usage_snap,
                kv_telemetry={
                    "cache_reported": any_cache_reported,
                    "cache_hit_ratio": round(agg_hit_tokens / max(1, agg_hit_tokens + agg_miss_tokens), 4),
                    "prompt_cache_hit_tokens": agg_hit_tokens,
                    "prompt_cache_miss_tokens": agg_miss_tokens,
                    "reasoning_tokens": agg_reasoning_tokens,
                    "gateway_stripped_reasoning": any_stripped_reasoning,
                    "relay_pool_jitter_warning": any_relay_jitter,
                },
            )

            # Truncation guard: if G0/G1/G2 hit finish_reason="length" with empty content, escalate!
            tool_calls = msg.get("tool_calls") or []
            content_txt = msg.get("content") or ""
            if finish_reason == "length" and not content_txt.strip() and not tool_calls:
                if auto_escalate_on_stall and cur_decision.gear != "G3":
                    return "TRUNCATED_COT", "Reasoning exhausted max_tokens quota with empty content.", True
                return "TRUNCATED_COT", "Output truncated (finish_reason=length) before final answer.", False

            if not tool_calls:
                # Optional Phase-2 Verification with deliberate mid-turn `role="system"` GC (Pitfall #1 Fix)
                if verification_phase_prompt and not phase_gc_done:
                    phase_gc_done = True
                    messages.append({
                        "role": "assistant",
                        "content": content_txt,
                        "reasoning_content": raw_reasoning if raw_reasoning is not None else "",
                    })
                    # Deliberate mid-turn system message triggers V4.1 `drop_thinking` GC across Phase 1!
                    messages.append({
                        "role": "system",
                        "content": f"[PHASE_2_VERIFICATION_ANCHOR] {verification_phase_prompt}",
                    })
                    tracker.add_step(
                        task_id,
                        "阶段切换：注入中段 System 锚点回收旧思考链，进入独立验证阶段",
                    )
                    continue

                tracker.add_step(task_id, f"[{cur_decision.gear}] 第 {step} 轮收敛输出结论")
                return "PASS", content_txt, False

            # Preserve `reasoning_content` key unconditionally when thinking is active (Pitfall #3a Fix)
            assistant_msg: Dict[str, Any] = {
                "role": "assistant",
                "content": content_txt,
                "tool_calls": tool_calls,
            }
            if cur_decision.thinking or ("reasoning_content" in msg):
                assistant_msg["reasoning_content"] = raw_reasoning if raw_reasoning is not None else ""
            messages.append(assistant_msg)

            step_tool_messages: List[Dict[str, Any]] = []
            step_had_fault = False
            step_fault_sigs: List[str] = []

            for tc in tool_calls:
                fn = tc.get("function") or {}
                fn_name = str(fn.get("name") or "")
                raw_args = fn.get("arguments") or "{}"
                try:
                    fn_args = json.loads(raw_args) if isinstance(raw_args, str) else dict(raw_args)
                except Exception:
                    fn_args = {}

                # Runner-side `tool_allowlist` enforcement (Layer 0 stays frozen!)
                if fn_name not in allowed_tools:
                    blocked_tool_attempts += 1
                    tool_out = (
                        f"Error: Tool '{fn_name}' is disabled for this ticket by execution_guard.tool_allowlist. "
                        f"Permitted tools: {allowed_tools}"
                    )
                    step_label = f"权限拦截: {fn_name} 不在工单白名单内"
                    file_uri = None
                    step_had_fault = True
                    step_fault_sigs.append(f"allowlist:{fn_name}")
                else:
                    tool_out, step_label, file_uri, anchor, patch_p = execute_frozen_worker_tool(
                        workspace_dir,
                        fn_name,
                        fn_args,
                        base_exec_explorer_fn,
                        task_id,
                    )
                    if anchor and anchor not in evidence_anchors:
                        evidence_anchors.append(anchor)
                    if patch_p:
                        saved_patch_path = patch_p
                    if tool_out.startswith(("Error:", "Access denied:", "Tool execution error")):
                        step_had_fault = True
                        step_fault_sigs.append(f"{fn_name}:{canonical_json(fn_args)}:{tool_out[:100]}")

                tracker.add_step(
                    task_id,
                    step_label,
                    detail=canonical_json(fn_args),
                    file_uri=file_uri,
                    current_action=f"[{cur_decision.gear}] 第 {step}/{max_steps} 轮：{step_label}",
                )
                step_tool_messages.append({
                    "role": "tool",
                    "tool_call_id": str(tc.get("id") or f"call_{step}"),
                    "content": tool_out,
                })

            # Consecutive identical error circuit breaker -> trip & escalate to G3!
            if step_had_fault and step_fault_sigs:
                cur_sig = "|".join(step_fault_sigs)
                if cur_sig == last_fault_sig:
                    consecutive_faults += 1
                else:
                    last_fault_sig = cur_sig
                    consecutive_faults = 1
                if consecutive_faults >= 2:
                    circuit_breaker_tripped = True
                    tracker.add_step(
                        task_id,
                        f"状态机熔断：同一工具报错连续出现 2 次 ({step_fault_sigs[0][:80]})",
                    )
                    can_escalate = bool(auto_escalate_on_stall and cur_decision.gear != "G3")
                    return (
                        "CIRCUIT_BREAKER",
                        f"Repeated tool fault tripped circuit breaker: {step_fault_sigs[0]}",
                        can_escalate,
                    )
            else:
                last_fault_sig = None
                consecutive_faults = 0

            # Lossless Supervisor Convergence Nudge at `max_steps - 2` (Pitfall #1 Fix):
            # Append directly to the LAST `role="tool"` output so `find_last_user_index` DOES NOT
            # advance and `drop_thinking` DOES NOT wipe prior reasoning scratchpads or trajectory KV!
            remaining = max_steps - step
            if remaining in (1, 2) and step_tool_messages:
                step_tool_messages[-1]["content"] += (
                    f"\n\n[SUPERVISOR] 剩余工具调用配额仅 {remaining} 次。"
                    "立即停止发散搜索，汇总当前已确认的代码与行号证据（如需补丁立即调用 propose_patch）并输出最终结论。"
                )
                if remaining == 2:
                    tracker.add_step(task_id, "督导收敛插桩：已通过 tool 尾部无损注入倒数 2 步收敛指令")

            messages.extend(step_tool_messages)

        # Max steps reached: request final synthesis via a tool-disabled turn
        tracker.update_task(task_id, current_action=f"[{cur_decision.gear}] 已达步数上限，正在强制收敛摘要...")
        synth_payload = apply_gear_to_payload(
            {
                "model": model,
                "messages": messages
                + [
                    {
                        "role": "user",
                        "content": (
                            "[SUPERVISOR_FINALIZE] Tool quota exhausted. Produce your structured "
                            "executive summary and evidence anchors immediately."
                        ),
                    }
                ],
                "tools": FROZEN_WORKER_TOOLS,
                "tool_choice": "none",
                "stream": False,
            },
            decision=cur_decision,
            model_id=model,
            wire_dialect=wire_dialect,
            explicit_max_tokens=max_output_tokens,
        )
        st2, d2, _ = post_chat_with_wire_fallback(http_json_fn, base_url, synth_payload, timeout=180.0)
        synth_text = ""
        if 200 <= st2 < 300 and isinstance(d2, dict) and d2.get("choices"):
            synth_text = ((d2["choices"][0].get("message") or {}).get("content") or "").strip()
        return "PARTIAL_MAX_STEPS", synth_text or "Reached max_react_steps without final text.", False

    try:
        attempt_status, final_summary, should_escalate = _execute_attempt(decision)

        if should_escalate and decision.gear != "G3":
            escalated_from = decision.gear
            esc_profile = dataclasses.replace(profile, retry_count=1)
            decision = route_reasoning_gear(esc_profile, explicit_gear="G3")
            tracker.add_step(
                task_id,
                f"变速箱自动升档：{escalated_from} -> G3 (攻坚满血档)，从 Layer 2 锚点干净分叉重试",
                current_action="已升档至 G3 (effort=max)，正在重新攻坚...",
            )
            attempt_status, final_summary, _ = _execute_attempt(
                decision,
                escalation_note=(
                    f"Prior {escalated_from} attempt halted ({attempt_status}): {final_summary[:240]}. "
                    "Avoid repeating the failing tool call; diagnose root cause directly."
                ),
            )
            if attempt_status == "PASS":
                attempt_status = "ESCALATED_PASS"

        ok = attempt_status in ("PASS", "ESCALATED_PASS", "PARTIAL_MAX_STEPS")
        final_anchors = _extract_evidence_anchors(final_summary, evidence_anchors)

        combined_usage = {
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
            gateway_stripped_reasoning=any_stripped_reasoning,
            expected_shared_cache=bool(snapshot_rec),
        )
        final_telemetry["relay_pool_jitter_warning"] = any_relay_jitter
        if all_wire_adaptations:
            final_telemetry["wire_adaptations"] = all_wire_adaptations

        tracker.finish_task(
            task_id,
            ok=ok,
            actual_model=model,
            result_preview=final_summary,
            error="" if ok else final_summary,
            usage=combined_usage,
            fallback_from=fallback_from,
        )
        tracker.update_task(
            task_id,
            gear=decision.gear,
            escalated_from=escalated_from,
            pool_tag=decision.pool_tag,
            kv_telemetry=final_telemetry,
        )

        envelope: Dict[str, Any] = {
            "protocol_version": "1.3",
            "ok": ok,
            "task_id": task_id,
            "status": attempt_status if ok else "FAIL",
            "cache_pool_binding": {
                "corpus_snapshot_id": corpus_snapshot_id or None,
                "model": model,
                "gear": decision.gear,
                "pool_tag": decision.pool_tag,
                "escalated_from": escalated_from or None,
                "gear_route_reason": decision.reason,
                "frozen_tools_hash": FROZEN_TOOLS_HASH,
            },
            "executive_summary": final_summary.strip(),
            "deliverables": {
                "unified_diff_path": saved_patch_path,
                "evidence_anchors": final_anchors,
            },
            "verification_gate": {
                "steps_consumed": steps_consumed,
                "blocked_tool_attempts": blocked_tool_attempts,
                "circuit_breaker_tripped": circuit_breaker_tripped,
                "elapsed_seconds": round(time.time() - t0, 2),
            },
            "telemetry": final_telemetry,
        }
        if prewarm_result:
            envelope["anchor_prewarm"] = prewarm_result
        if fallback_from:
            envelope["fallback_from"] = fallback_from
        return envelope
    except Exception as exc:
        tracker.finish_task(task_id, ok=False, error=str(exc), fallback_from=fallback_from)
        raise
