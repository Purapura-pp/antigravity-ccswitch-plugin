#!/usr/bin/env python3
"""
Dual-Layer 5-Channel Circuit Breaker, Unidirectional Escalation Router (Rank 10 - Rank 60),
Ticket Capability Scoreboard, and Cross-Model Hot Handover Scrubber for
`antigravity-ccswitch-plugin` (v1.5.0).

Enforces:
1. Strict Unidirectional Escalation (`final_rank >= initial_rank`; capability hop `target_rank > current_rank`):
   - `Rank 10` (`deepseek-v4-flash` / `deepseek-flash`)
   - `Rank 20` (Antigravity built-in `Gemini 4 Hydrogen` / `Neon`, `neon_calibrated_rank = 20`;
     NEVER receives fallback traffic from `Rank >= 30`!)
   - `Rank 30` (`gpt-6.2-sol`)
   - `Rank 40` (`gpt-6-astra`)
   - `Rank 50` (`gpt-6.2-astra`)
   - `Rank 55` (`gpt-6.3-astra` — preferred direct Astra escalation target on mid-ticket capability hops!)
   - `Rank 60` (Antigravity `Argon`/`Carbon` high-tier subagent or `Master Self`, with anti-implicit-downgrade guard)
2. Dual-Layer Fault Isolation:
   - Channel sliding-window weighted error breaker (`1.0` hard fault, `0.6` HTTP 429) + exponential backoff
     + single-flight `HALF_OPEN` probe mutex (`probe_in_flight = True`);
   - Ticket semantic capability faults isolated from channel error rate, with 2nd-order `QUALITY_DEGRADED`
     breaker if `>= 50%` of last 10 completed tickets (min 6) required capability escalation;
   - `PAYLOAD_FATAL` (`context_length_exceeded`, corrupt media) adds `0.0` weight to all 5 channels
     and jumps directly to `Rank 60`.
3. Cross-Model Hot Handover:
   - Strips all historical `reasoning_content` / `reasoning` fields across model switches and appends
     `[ESCALATION_HANDOVER]` with the last 4 normalized `failed_attempts_log` entries.
"""

from collections import deque
from dataclasses import dataclass, field
import hashlib
import re
import threading
import time
from typing import Any, Callable, Deque, Dict, List, Literal, Optional, Sequence, Set, Tuple

from sse_client import (
    FaultClassification,
    RANK_DEEPSEEK_FLASH,
    RANK_GPT_62_ASTRA,
    RANK_GPT_62_SOL,
    RANK_GPT_63_ASTRA,
    RANK_GPT_6_ASTRA,
    RANK_HOST_FAST,
    RANK_HOST_TOP,
    SPEC_BY_CANONICAL,
    WHITELIST_CANONICAL_IDS,
    WHITELIST_SPECS,
    WhitelistModelSpec,
    resolve_whitelist_model,
)

BreakerStateLiteral = Literal["CLOSED", "OPEN", "HALF_OPEN"]
EnvelopeStatusLiteral = Literal[
    "PASS",
    "FAIL",
    "ESCALATE_TO_ANTIGRAVITY_FAST_SUBAGENT",
    "ESCALATE_TO_ANTIGRAVITY_HIGH_SUBAGENT",
    "ESCALATE_TO_MASTER_SELF",
]


# ---------------------------------------------------------------------------
# Per-Channel Sliding Window & Single-Flight `HALF_OPEN` Breaker
# ---------------------------------------------------------------------------

@dataclass
class WindowSample:
    mono_ts: float
    weight: float
    is_hard: bool
    reason_code: str


class ChannelCircuitBreaker:
    """
    Implements PRD Section 3.4 per-channel sliding-window circuit breaker with:
    - Weighted sliding window (`window_seconds`, `max_samples`, `min_samples`, `error_rate_threshold`)
    - Consecutive hard error trip (`consecutive_hard_limit`)
    - 2nd-order `QUALITY_DEGRADED` breaker (>=50% capability escalations in last 10 tickets, min 6)
    - Exponential backoff cooldown (`cooldown_base_s * 2**step` capped at `cooldown_max_s`)
    - Single-flight `HALF_OPEN` probe (`probe_in_flight = True`)
    """

    def __init__(
        self,
        spec: WhitelistModelSpec,
        clock_fn: Callable[[], float] = time.monotonic,
    ) -> None:
        self.spec = spec
        self._clock = clock_fn
        self._transition_cb: Optional[Callable[[Dict[str, Any]], None]] = None
        self.state: BreakerStateLiteral = "CLOSED"
        self.samples: Deque[WindowSample] = deque()
        self.consecutive_hard_errors: int = 0
        self.backoff_step: int = 0
        self.open_until_mono: float = 0.0
        self.probe_in_flight: bool = False
        self.trip_reason: str = ""
        self.quality_degraded: bool = False
        self.ticket_escalation_window: Deque[bool] = deque(maxlen=10)
        self.total_calls: int = 0
        self.total_faults: int = 0
        self.total_tickets: int = 0
        self.total_escalated_tickets: int = 0
        self.exempted_heavy_cot_count: int = 0
        self.last_fault_code: str = ""
        self.last_fault_detail: str = ""

    def _emit_transition(self, prev_state: str, new_state: str, reason: str, cooldown_s: float = 0.0) -> None:
        cb = self._transition_cb
        if cb is None:
            return
        err_r = (
            round(sum(s.weight for s in self.samples) / float(len(self.samples)), 4)
            if self.samples
            else 0.0
        )
        payload = {
            "channel": self.spec.canonical_id,
            "rank": self.spec.rank,
            "prev_state": prev_state,
            "new_state": new_state,
            "reason": reason,
            "cooldown_s": round(cooldown_s, 1),
            "backoff_step": self.backoff_step,
            "weighted_error_rate": err_r,
            "consecutive_hard_errors": self.consecutive_hard_errors,
            "window_samples": [{"weight": s.weight, "code": s.reason_code} for s in self.samples],
        }
        try:
            cb(payload)
        except Exception:
            pass

    def _prune_window(self, now_mono: float) -> None:
        cutoff = now_mono - self.spec.window_seconds
        while self.samples and self.samples[0].mono_ts < cutoff:
            self.samples.popleft()
        while len(self.samples) > self.spec.max_samples:
            self.samples.popleft()

    def weighted_error_rate(self, now_mono: Optional[float] = None) -> float:
        now = self._clock() if now_mono is None else now_mono
        self._prune_window(now)
        if not self.samples:
            return 0.0
        return sum(s.weight for s in self.samples) / float(len(self.samples))

    def passive_escalation_rate(self) -> float:
        if not self.ticket_escalation_window:
            return 0.0
        return sum(1 for x in self.ticket_escalation_window if x) / float(len(self.ticket_escalation_window))

    def cooldown_remaining_s(self, now_mono: Optional[float] = None) -> float:
        now = self._clock() if now_mono is None else now_mono
        if self.state != "OPEN":
            return 0.0
        return max(0.0, self.open_until_mono - now)

    def _trip_open(self, now_mono: float, reason: str, increment_backoff: bool = False) -> None:
        prev = self.state
        if increment_backoff:
            self.backoff_step += 1
        cooldown = min(
            self.spec.cooldown_max_s,
            self.spec.cooldown_base_s * (2 ** self.backoff_step),
        )
        self.state = "OPEN"
        self.probe_in_flight = False
        self.open_until_mono = now_mono + cooldown
        self.trip_reason = reason
        self._emit_transition(prev, "OPEN", reason, cooldown)

    def try_acquire(self, now_mono: Optional[float] = None) -> Tuple[bool, bool]:
        """
        Checks whether a request may be routed to this channel.
        Returns `(allowed, is_half_open_probe)`.
        """
        now = self._clock() if now_mono is None else now_mono
        if self.state == "CLOSED":
            return True, False

        if self.state == "OPEN":
            if now < self.open_until_mono:
                return False, False
            # Cooldown expired -> transition to HALF_OPEN and grant single-flight probe token!
            self.state = "HALF_OPEN"
            self.probe_in_flight = True
            self._emit_transition("OPEN", "HALF_OPEN", "cooldown_expired_single_flight_probe", 0.0)
            return True, True

        # HALF_OPEN: strictly single-flight!
        if not self.probe_in_flight:
            self.probe_in_flight = True
            return True, True
        return False, False

    def is_routable_peek(self, now_mono: Optional[float] = None) -> bool:
        """Non-mutating peek used for UI / diagnostics without claiming a HALF_OPEN probe slot."""
        now = self._clock() if now_mono is None else now_mono
        if self.state == "CLOSED":
            return True
        if self.state == "OPEN":
            return now >= self.open_until_mono
        return not self.probe_in_flight

    def record_call_fault(
        self,
        fault: FaultClassification,
        *,
        is_probe: bool = False,
        now_mono: Optional[float] = None,
    ) -> None:
        """
        Updates channel state after an SSE call completes.
        - `PAYLOAD_FATAL` adds 0.0 error weight and never trips or increments counters (AC 5).
        - `TICKET_SEMANTIC_FAULT` is handled separately at ticket level (AC 4).
        """
        now = self._clock() if now_mono is None else now_mono

        if fault.bucket == "PAYLOAD_FATAL":
            if is_probe and self.state == "HALF_OPEN":
                # Release single-flight lock without penalizing the channel
                self.probe_in_flight = False
            return

        if fault.bucket == "TICKET_SEMANTIC_FAULT":
            if fault.reason_code == "heavy_cot_deadline_exceeded":
                self.exempted_heavy_cot_count += 1
            if is_probe and self.state == "HALF_OPEN":
                self.probe_in_flight = False
            return

        self.total_calls += 1
        self._prune_window(now)

        if fault.bucket == "NONE":
            self.consecutive_hard_errors = 0
            if is_probe or self.state == "HALF_OPEN":
                # Single-flight probe succeeded -> full recovery to CLOSED!
                prev = self.state
                self.state = "CLOSED"
                self.probe_in_flight = False
                self.backoff_step = 0
                self.open_until_mono = 0.0
                self.trip_reason = ""
                self.quality_degraded = False
                self.samples.clear()
                self.ticket_escalation_window.clear()
                self._emit_transition(prev, "CLOSED", "half_open_probe_succeeded", 0.0)
            else:
                self.samples.append(WindowSample(now, 0.0, False, "ok"))
                self._prune_window(now)
            return

        # `CHANNEL_FAULT`
        self.total_faults += 1
        self.last_fault_code = fault.reason_code
        self.last_fault_detail = fault.detail
        self.samples.append(WindowSample(now, fault.weight, fault.is_hard_channel_error, fault.reason_code))
        self._prune_window(now)

        if fault.is_hard_channel_error:
            self.consecutive_hard_errors += 1

        if is_probe or self.state == "HALF_OPEN":
            self._trip_open(
                now,
                reason=f"half_open_probe_failed:{fault.reason_code}",
                increment_backoff=True,
            )
            return

        if self.state == "CLOSED":
            if self.consecutive_hard_errors >= self.spec.consecutive_hard_limit:
                self._trip_open(
                    now,
                    reason=f"consecutive_hard_errors_{self.consecutive_hard_errors}:{fault.reason_code}",
                    increment_backoff=False,
                )
            elif len(self.samples) >= self.spec.min_samples:
                err_rate = sum(s.weight for s in self.samples) / float(len(self.samples))
                if err_rate >= self.spec.error_rate_threshold:
                    self._trip_open(
                        now,
                        reason=f"weighted_error_rate_{err_rate:.2f}:{fault.reason_code}",
                        increment_backoff=False,
                    )

    def record_ticket_completion(
        self,
        *,
        escalated_for_capability: bool,
        now_mono: Optional[float] = None,
    ) -> bool:
        """
        Records whether a ticket on this channel completed cleanly (`False`) or was forced to
        escalate mid-ticket due to capability faults (`True`).
        Trips 2nd-order `QUALITY_DEGRADED` breaker if >=50% of last 10 tickets (min 6) escalated.
        Returns True if `QUALITY_DEGRADED` tripped.
        """
        now = self._clock() if now_mono is None else now_mono
        self.total_tickets += 1
        if escalated_for_capability:
            self.total_escalated_tickets += 1
        self.ticket_escalation_window.append(bool(escalated_for_capability))

        if len(self.ticket_escalation_window) >= 6:
            esc_rate = self.passive_escalation_rate()
            if esc_rate >= 0.50 and self.state == "CLOSED":
                self.quality_degraded = True
                self._trip_open(
                    now,
                    reason=f"quality_degraded_escalation_rate_{esc_rate:.2f}",
                    increment_backoff=False,
                )
                return True
        return False

    def snapshot_dict(self, now_mono: Optional[float] = None) -> Dict[str, Any]:
        now = self._clock() if now_mono is None else now_mono
        err_rate = self.weighted_error_rate(now)
        rem_s = self.cooldown_remaining_s(now)
        # Visual state label (`HEALTHY` / `PROBING` / `OPEN`)
        effective_state = self.state
        if self.state == "OPEN" and rem_s <= 0.0:
            effective_state = "HALF_OPEN"
        ui_badge = (
            "HEALTHY"
            if effective_state == "CLOSED"
            else ("PROBING" if effective_state == "HALF_OPEN" else f"OPEN · {int(round(rem_s))}s")
        )
        return {
            "canonical_id": self.spec.canonical_id,
            "rank": self.spec.rank,
            "family": self.spec.family,
            "state": effective_state,
            "ui_state_badge": ui_badge,
            "probe_in_flight": self.probe_in_flight,
            "cooldown_remaining_s": round(rem_s, 1),
            "backoff_step": self.backoff_step,
            "window_sample_count": len(self.samples),
            "weighted_error_rate": round(err_rate, 4),
            "consecutive_hard_errors": self.consecutive_hard_errors,
            "passive_escalation_rate": round(self.passive_escalation_rate(), 4),
            "ticket_window_count": len(self.ticket_escalation_window),
            "quality_degraded": self.quality_degraded,
            "trip_reason": self.trip_reason,
            "total_calls": self.total_calls,
            "total_faults": self.total_faults,
            "total_tickets": self.total_tickets,
            "total_escalated_tickets": self.total_escalated_tickets,
            "exempted_heavy_cot_count": self.exempted_heavy_cot_count,
            "last_fault_code": self.last_fault_code,
            "last_fault_detail": self.last_fault_detail,
            "window_samples": [{"weight": s.weight, "code": s.reason_code} for s in self.samples],
        }


# ---------------------------------------------------------------------------
# Unidirectional Escalation Router (Rank 10 -> Rank 60)
# ---------------------------------------------------------------------------

@dataclass
class RouteSelection:
    kind: Literal["EXTERNAL_CHANNEL", "HOST_HANDOVER"]
    rank: int
    canonical_model: str
    is_half_open_probe: bool = False
    handover_status: Optional[EnvelopeStatusLiteral] = None
    recommended_host_model: Optional[str] = None
    reason: str = ""


class UnidirectionalRouter:
    """
    Thread-safe 5-Channel Circuit Breaker & Unidirectional Escalation Router.
    Guarantees `final_rank >= initial_rank` and `Rank >= 30` NEVER touches `Rank 20` (`FAST_SUBAGENT`).
    """

    def __init__(self, clock_fn: Callable[[], float] = time.monotonic) -> None:
        self._lock = threading.Lock()
        self._clock = clock_fn
        self._transition_cb: Optional[Callable[[Dict[str, Any]], None]] = None
        # PRD Section 2.3: Neon conservatively locked at Rank 20 until hardware/bit-op benchmark passes
        self.neon_calibrated_rank: int = RANK_HOST_FAST
        self.neon_benchmark_passed: bool = False
        self.max_escalation_hops: int = 2
        self._breakers: Dict[str, ChannelCircuitBreaker] = {
            s.canonical_id: ChannelCircuitBreaker(s, clock_fn=clock_fn)
            for s in WHITELIST_SPECS
        }
        # Host takeover telemetry counters for UI & `#ccswitch` hook
        self.host_takeover_stats: Dict[str, int] = {
            "rank20_fast_subagent": 0,
            "rank60_high_subagent": 0,
            "rank60_master_self": 0,
            "payload_fatal_aborts": 0,
        }

    def set_transition_callback(self, cb: Optional[Callable[[Dict[str, Any]], None]]) -> None:
        with self._lock:
            self._transition_cb = cb
            for brk in self._breakers.values():
                brk._transition_cb = cb

    def reset_all(self) -> None:
        cb_ref: Optional[Callable[[Dict[str, Any]], None]] = None
        with self._lock:
            cb_ref = self._transition_cb
            self.neon_calibrated_rank = RANK_HOST_FAST
            self.neon_benchmark_passed = False
            self._breakers = {
                s.canonical_id: ChannelCircuitBreaker(s, clock_fn=self._clock)
                for s in WHITELIST_SPECS
            }
            for brk in self._breakers.values():
                brk._transition_cb = cb_ref
            for k in self.host_takeover_stats:
                self.host_takeover_stats[k] = 0
        if cb_ref is not None:
            try:
                cb_ref({
                    "channel": "ALL_CHANNELS",
                    "rank": 0,
                    "prev_state": "ANY",
                    "new_state": "CLOSED",
                    "reason": "manual_reset_all_breakers",
                    "cooldown_s": 0.0,
                    "backoff_step": 0,
                    "weighted_error_rate": 0.0,
                    "consecutive_hard_errors": 0,
                    "window_samples": [],
                })
            except Exception:
                pass

    def calibrate_neon_rank(self, target_rank: int, benchmark_passed: bool = False) -> int:
        with self._lock:
            if target_rank > RANK_HOST_FAST and not benchmark_passed:
                raise ValueError(
                    "Cannot promote `neon_calibrated_rank` above Rank 20 without passing the >=10-step "
                    "state retention & bit-manipulation parity benchmark against gpt-6.2-sol."
                )
            self.neon_calibrated_rank = RANK_HOST_FAST if target_rank <= RANK_HOST_FAST else min(30, target_rank)
            self.neon_benchmark_passed = bool(benchmark_passed and self.neon_calibrated_rank >= 30)
            return self.neon_calibrated_rank

    def get_breaker(self, model_or_alias: str) -> ChannelCircuitBreaker:
        spec = resolve_whitelist_model(model_or_alias)
        with self._lock:
            return self._breakers[spec.canonical_id]

    def record_call_fault(
        self,
        model_or_alias: str,
        fault: FaultClassification,
        *,
        is_probe: bool = False,
    ) -> None:
        spec = resolve_whitelist_model(model_or_alias)
        with self._lock:
            if fault.bucket == "PAYLOAD_FATAL":
                self.host_takeover_stats["payload_fatal_aborts"] += 1
            self._breakers[spec.canonical_id].record_call_fault(
                fault,
                is_probe=is_probe,
                now_mono=self._clock(),
            )

    def record_ticket_completion(self, model_or_alias: str, *, escalated_for_capability: bool) -> bool:
        spec = resolve_whitelist_model(model_or_alias)
        with self._lock:
            return self._breakers[spec.canonical_id].record_ticket_completion(
                escalated_for_capability=escalated_for_capability,
                now_mono=self._clock(),
            )

    def _build_rank60_selection_locked(
        self,
        *,
        remaining_steps: int,
        heavy_context_output: bool,
        host_high_subagent_available: bool,
        reason: str,
    ) -> RouteSelection:
        # PRD Section 3.1.2 & 3.3: Anti-implicit-downgrade pre-check!
        # If high-tier native subagent (Argon/Carbon) is unavailable, NEVER downgrade to flash/Hydrogen;
        # force FALLBACK_TO_MASTER_SELF (`ESCALATE_TO_MASTER_SELF`)!
        if not host_high_subagent_available:
            self.host_takeover_stats["rank60_master_self"] += 1
            return RouteSelection(
                kind="HOST_HANDOVER",
                rank=RANK_HOST_TOP,
                canonical_model="antigravity-master-self",
                handover_status="ESCALATE_TO_MASTER_SELF",
                recommended_host_model="master_self",
                reason=f"{reason} (high_subagent_unavailable -> forced Master Self to prevent downgrade)",
            )

        if remaining_steps >= 3 or heavy_context_output:
            self.host_takeover_stats["rank60_high_subagent"] += 1
            return RouteSelection(
                kind="HOST_HANDOVER",
                rank=RANK_HOST_TOP,
                canonical_model="antigravity-high-subagent",
                handover_status="ESCALATE_TO_ANTIGRAVITY_HIGH_SUBAGENT",
                recommended_host_model="pro",
                reason=f"{reason} (remaining_steps={remaining_steps}, heavy_context={heavy_context_output} -> pro subagent)",
            )

        self.host_takeover_stats["rank60_master_self"] += 1
        return RouteSelection(
            kind="HOST_HANDOVER",
            rank=RANK_HOST_TOP,
            canonical_model="antigravity-master-self",
            handover_status="ESCALATE_TO_MASTER_SELF",
            recommended_host_model="master_self",
            reason=f"{reason} (short remaining tail -> Master Self finish)",
        )

    def _build_rank20_selection_locked(self, *, requires_reasoning: bool, reason: str) -> RouteSelection:
        self.host_takeover_stats["rank20_fast_subagent"] += 1
        host_variant = "gemini-4-hydrogen-thinking" if requires_reasoning else "gemini-4-hydrogen"
        return RouteSelection(
            kind="HOST_HANDOVER",
            rank=RANK_HOST_FAST,
            canonical_model=host_variant,
            handover_status="ESCALATE_TO_ANTIGRAVITY_FAST_SUBAGENT",
            recommended_host_model="flash",
            reason=reason,
        )

    def select_for_initial_or_channel_fault(
        self,
        *,
        requested_model: str,
        current_rank: Optional[int] = None,
        expected_steps: int = 4,
        remaining_steps: int = 4,
        allow_host_rank20: bool = True,
        requires_reasoning: bool = True,
        has_images_and_relay_no_vision: bool = False,
        heavy_context_output: bool = False,
        host_high_subagent_available: bool = True,
        excluded_channels: Optional[Set[str]] = None,
    ) -> RouteSelection:
        """
        PRD Section 3.2.1: Initial Dispatch & Channel-Fault Step-Up Routing.
        - Validates `requested_model` against the 5-model whitelist (raises `WhitelistValidationError` if outside).
        - Strictly enforces `target_rank >= required_rank` (where `required_rank = max(initial_rank, current_rank)`).
        - `Rank 20` (`FAST_SUBAGENT`) is ONLY eligible when `required_rank == 10`, `Rank 10` is unavailable,
          `allow_host_rank20=True`, and (`expected_steps >= 5` or `has_images_and_relay_no_vision`).
          `Rank >= 30` tickets are physically forbidden from ever entering `Rank 20`.
        """
        init_spec = resolve_whitelist_model(requested_model)
        floor_rank = max(init_spec.rank, int(current_rank or init_spec.rank))
        excluded = set(excluded_channels or set())

        with self._lock:
            now = self._clock()

            # 1. If Rank 10 is eligible and healthy, route to `deepseek-v4-flash`
            if floor_rank == RANK_DEEPSEEK_FLASH and "deepseek-v4-flash" not in excluded:
                if not has_images_and_relay_no_vision:
                    ok, is_probe = self._breakers["deepseek-v4-flash"].try_acquire(now)
                    if ok:
                        return RouteSelection(
                            kind="EXTERNAL_CHANNEL",
                            rank=RANK_DEEPSEEK_FLASH,
                            canonical_model="deepseek-v4-flash",
                            is_half_open_probe=is_probe,
                            reason="Primary Rank 10 channel healthy" if not is_probe else "Single-flight HALF_OPEN probe on Rank 10",
                        )

            # 2. Rank 10 unavailable: check Rank 20 host fast upgrade eligibility
            # HARD INVARIANT (AC 1): `floor_rank` MUST be strictly `< 30` (i.e. Rank 10 ONLY)!
            if (
                floor_rank == RANK_DEEPSEEK_FLASH
                and allow_host_rank20
                and (expected_steps >= 5 or has_images_and_relay_no_vision)
            ):
                return self._build_rank20_selection_locked(
                    requires_reasoning=requires_reasoning,
                    reason=(
                        "Rank 10 unavailable on multi-step/multimodal ticket "
                        f"(expected_steps={expected_steps}, vision_blocked={has_images_and_relay_no_vision}) -> Rank 20 Hydrogen"
                    ),
                )

            # 3. Step strictly upward through external whitelist channels (`30 -> 40 -> 50 -> 55`)
            for spec in WHITELIST_SPECS:
                if spec.rank < floor_rank or spec.canonical_id in excluded:
                    continue
                ok, is_probe = self._breakers[spec.canonical_id].try_acquire(now)
                if ok:
                    return RouteSelection(
                        kind="EXTERNAL_CHANNEL",
                        rank=spec.rank,
                        canonical_model=spec.canonical_id,
                        is_half_open_probe=is_probe,
                        reason=(
                            f"Direct match {spec.canonical_id} (Rank {spec.rank})"
                            if spec.rank == init_spec.rank and not excluded
                            else f"Unidirectional channel step-up to {spec.canonical_id} (Rank {spec.rank})"
                        ),
                    )

            # 4. All external channels >= floor_rank unavailable -> jump to Rank 60 Host Top!
            return self._build_rank60_selection_locked(
                remaining_steps=remaining_steps,
                heavy_context_output=heavy_context_output,
                host_high_subagent_available=host_high_subagent_available,
                reason=f"All external whitelist channels >= Rank {floor_rank} unavailable/tripped -> Rank 60 host takeover",
            )

    def select_for_capability_escalation(
        self,
        *,
        initial_rank: int,
        current_rank: int,
        escalation_hops_so_far: int,
        expected_steps: int = 4,
        remaining_steps: int = 4,
        allow_host_rank20: bool = True,
        requires_reasoning: bool = True,
        heavy_context_output: bool = False,
        host_high_subagent_available: bool = True,
        excluded_channels: Optional[Set[str]] = None,
        trigger_reason: str = "ticket_capability_fault",
    ) -> RouteSelection:
        """
        PRD Section 3.2.2 & 3.5: Mid-Ticket Capability Escalation (`target_rank > current_rank`).
        - Enforces `max_escalation_hops = 2` inside external channels; exceeding 2 hops jumps to `Rank 60`.
        - From `Rank 10`:
          * If `expected_steps >= 5` and `allow_host_rank20=True` -> `Rank 20` (`FAST_SUBAGENT`).
          * Else -> `Rank 30` (`gpt-6.2-sol`), falling through to Astra direct-top if `Rank 30` is tripped.
        - Entering Astra tier (from `Rank <= 30`, `Rank 40`, or `Rank 50`):
          * **Prefers healthy `gpt-6.3-astra` (`Rank 55`, `"ultra"`) DIRECTLY** (`[55, 50, 40]` filtered by
            `spec.rank > max(initial_rank, current_rank)`), avoiding burning 3 consecutive `"ultra"` CoTs!
        """
        strict_min_rank = max(initial_rank, current_rank) + 1
        excluded = set(excluded_channels or set())

        with self._lock:
            now = self._clock()

            if escalation_hops_so_far >= self.max_escalation_hops:
                return self._build_rank60_selection_locked(
                    remaining_steps=remaining_steps,
                    heavy_context_output=heavy_context_output,
                    host_high_subagent_available=host_high_subagent_available,
                    reason=f"Reached max_escalation_hops={self.max_escalation_hops} ({trigger_reason}) -> Rank 60 host takeover",
                )

            # From Rank 10 capability fault:
            if current_rank == RANK_DEEPSEEK_FLASH and initial_rank == RANK_DEEPSEEK_FLASH:
                if allow_host_rank20 and expected_steps >= 5:
                    return self._build_rank20_selection_locked(
                        requires_reasoning=requires_reasoning,
                        reason=f"Rank 10 capability escalation on >=5-step loop ({trigger_reason}) -> Rank 20 Hydrogen",
                    )
                if "gpt-6.2-sol" not in excluded:
                    ok, is_probe = self._breakers["gpt-6.2-sol"].try_acquire(now)
                    if ok:
                        return RouteSelection(
                            kind="EXTERNAL_CHANNEL",
                            rank=RANK_GPT_62_SOL,
                            canonical_model="gpt-6.2-sol",
                            is_half_open_probe=is_probe,
                            reason=f"Rank 10 capability escalation ({trigger_reason}) -> Rank 30 gpt-6.2-sol",
                        )

            # Entering or escalating within Astra tier: prefer highest healthy Astra (`55 -> 50 -> 40`)
            # while strictly enforcing `candidate.rank >= strict_min_rank` (never downgrade!).
            astra_direct_priority = ("gpt-6.3-astra", "gpt-6.2-astra", "gpt-6-astra")
            for cid in astra_direct_priority:
                spec = SPEC_BY_CANONICAL[cid]
                if spec.rank < strict_min_rank or cid in excluded:
                    continue
                ok, is_probe = self._breakers[cid].try_acquire(now)
                if ok:
                    return RouteSelection(
                        kind="EXTERNAL_CHANNEL",
                        rank=spec.rank,
                        canonical_model=cid,
                        is_half_open_probe=is_probe,
                        reason=f"Direct Astra capability escalation from Rank {current_rank} ({trigger_reason}) -> {cid} (Rank {spec.rank})",
                    )

            # No higher external channel available -> Rank 60 Host Top
            return self._build_rank60_selection_locked(
                remaining_steps=remaining_steps,
                heavy_context_output=heavy_context_output,
                host_high_subagent_available=host_high_subagent_available,
                reason=f"No healthy external channel > Rank {current_rank} for capability escalation ({trigger_reason}) -> Rank 60",
            )

    def select_for_payload_fatal(
        self,
        *,
        remaining_steps: int = 2,
        heavy_context_output: bool = False,
        host_high_subagent_available: bool = True,
        detail: str = "context_length_exceeded",
    ) -> RouteSelection:
        """PRD Section 3.4 & AC 5: Zero-retry direct Rank 60 jump on `PAYLOAD_FATAL`."""
        with self._lock:
            return self._build_rank60_selection_locked(
                remaining_steps=remaining_steps,
                heavy_context_output=heavy_context_output,
                host_high_subagent_available=host_high_subagent_available,
                reason=f"PAYLOAD_FATAL ({detail[:120]}) -> zero-retry direct Rank 60 diagnosis",
            )

    def snapshot_all_breakers(self) -> Dict[str, Dict[str, Any]]:
        with self._lock:
            now = self._clock()
            return {cid: self._breakers[cid].snapshot_dict(now) for cid in WHITELIST_CANONICAL_IDS}

    def snapshot_host_takeovers(self) -> Dict[str, Any]:
        with self._lock:
            return {
                **self.host_takeover_stats,
                "neon_calibrated_rank": self.neon_calibrated_rank,
                "neon_benchmark_passed": self.neon_benchmark_passed,
                "total_host_takeovers": (
                    self.host_takeover_stats["rank20_fast_subagent"]
                    + self.host_takeover_stats["rank60_high_subagent"]
                    + self.host_takeover_stats["rank60_master_self"]
                ),
            }


# ---------------------------------------------------------------------------
# Error Normalization Fingerprinter, Ticket Scoreboard & Hot Handover Scrubber
# ---------------------------------------------------------------------------

_ISO_TS_RE = re.compile(
    r"\b\d{4}-\d{2}-\d{2}[T\s]\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:?\d{2})?\b"
)
_TIME_RE = re.compile(r"\b\d{2}:\d{2}:\d{2}(?:\.\d+)?\b")
_HEX_RE = re.compile(r"\b0x[0-9a-fA-F]+\b")
_LINE_COL_RE = re.compile(
    r"(?::L?\d+(?:-L?\d+)?(?::\d+)?|\bline\s+\d+\b|\bcol(?:umn)?\s+\d+\b)",
    re.IGNORECASE,
)
_NUM_RE = re.compile(r"\b\d+\b")
_WS_RE = re.compile(r"\s+")


def normalize_error_fingerprint(error_text: str) -> Tuple[str, str]:
    """
    Normalizes compiler/tool error output by stripping timestamps, hex addresses, and line/column
    numbers before computing a 16-char SHA-1 fingerprint (PRD Section 3.5).
    Returns `(sha1_16, normalized_text)`.
    """
    s = (error_text or "").strip()
    s = _ISO_TS_RE.sub("<TS>", s)
    s = _TIME_RE.sub("<TIME>", s)
    s = _HEX_RE.sub("<HEX>", s)
    s = _LINE_COL_RE.sub(":<LINE>", s)
    s = _NUM_RE.sub("<N>", s)
    s = _WS_RE.sub(" ", s).strip().lower()
    fp = hashlib.sha1(s.encode("utf-8")).hexdigest()[:16]
    return fp, s[:240]


@dataclass
class TicketCapabilityScoreboard:
    """
    Tracks per-leg tool/verification failures for real-time mid-ticket capability escalation (PRD 3.5):
    1. `steps_on_leg >= 3` and `failed_steps_on_leg / steps_on_leg >= 0.60`
    2. `2` consecutive errors matching the same normalized SHA-1 fingerprint
    3. `2` cumulative tool schema/allowlist hallucinations on the leg
    """
    steps_on_leg: int = 0
    failed_steps_on_leg: int = 0
    protocol_hallucinations_on_leg: int = 0
    last_error_fingerprint: Optional[str] = None
    consecutive_fingerprint_hits: int = 0
    failed_attempts_log: List[Dict[str, Any]] = field(default_factory=list)

    def reset_for_new_leg(self) -> None:
        self.steps_on_leg = 0
        self.failed_steps_on_leg = 0
        self.protocol_hallucinations_on_leg = 0
        self.last_error_fingerprint = None
        self.consecutive_fingerprint_hits = 0

    def record_step(
        self,
        *,
        model: str,
        step_index: int,
        had_fault: bool,
        error_texts: Sequence[str] = (),
        protocol_hallucination_count: int = 0,
    ) -> Optional[str]:
        """
        Records one ReAct step's outcome and returns an escalation trigger reason string if
        any of the 3 capability escalation conditions is met, otherwise `None`.
        """
        self.steps_on_leg += 1
        self.protocol_hallucinations_on_leg += int(protocol_hallucination_count or 0)

        if had_fault:
            self.failed_steps_on_leg += 1
            joined_err = " | ".join(t for t in error_texts if t) or "unspecified_step_fault"
            fp, norm_preview = normalize_error_fingerprint(joined_err)
            if fp == self.last_error_fingerprint:
                self.consecutive_fingerprint_hits += 1
            else:
                self.last_error_fingerprint = fp
                self.consecutive_fingerprint_hits = 1

            self.failed_attempts_log.append({
                "model": model,
                "step": step_index,
                "fingerprint": fp,
                "error_excerpt": joined_err[:220],
                "normalized": norm_preview[:160],
            })
        else:
            self.last_error_fingerprint = None
            self.consecutive_fingerprint_hits = 0

        if self.protocol_hallucinations_on_leg >= 2:
            return f"protocol_hallucinations_x{self.protocol_hallucinations_on_leg}"

        if self.consecutive_fingerprint_hits >= 2 and self.last_error_fingerprint:
            return f"consecutive_same_error_fingerprint:{self.last_error_fingerprint}"

        if self.steps_on_leg >= 3:
            fail_ratio = self.failed_steps_on_leg / float(self.steps_on_leg)
            if fail_ratio >= 0.60:
                return f"step_failure_ratio_{self.failed_steps_on_leg}_of_{self.steps_on_leg}"

        return None


def scrub_messages_for_hot_handover(
    messages: Sequence[Dict[str, Any]],
    *,
    from_model: str,
    to_model: str,
    escalation_reason: str,
    failed_attempts_log: Sequence[Dict[str, Any]],
) -> List[Dict[str, Any]]:
    """
    PRD Section 3.5 Hot Handover Scrubber:
    1. Strips ALL heterogeneous `reasoning_content` and `reasoning` fields from historical messages.
    2. Preserves factual `system` / `user` / `assistant(content + tool_calls)` / `tool` trajectory
       (dropping any dangling incomplete assistant tool_call without matching tool outputs).
    3. Appends `[ESCALATION_HANDOVER]` block carrying the last 4 `failed_attempts_log` summaries.
    """
    cleaned: List[Dict[str, Any]] = []
    for msg in messages:
        role = msg.get("role")
        if role not in ("system", "user", "assistant", "tool"):
            continue
        item: Dict[str, Any] = {"role": role, "content": msg.get("content") if msg.get("content") is not None else ""}
        if role == "assistant" and msg.get("tool_calls"):
            item["tool_calls"] = list(msg["tool_calls"])
        elif role == "tool" and msg.get("tool_call_id"):
            item["tool_call_id"] = msg["tool_call_id"]
        # Explicitly verify `reasoning_content` and `reasoning` are NOT copied!
        cleaned.append(item)

    # Guard against dangling assistant tool_calls lacking tool responses at tail
    if cleaned and cleaned[-1].get("role") == "assistant" and cleaned[-1].get("tool_calls"):
        cleaned.pop()

    recent_failures = list(failed_attempts_log)[-4:]
    pitfall_lines = [
        "[ESCALATION_HANDOVER]",
        f"Escalated from `{from_model}` to `{to_model}` due to `{escalation_reason}`.",
        "Review the factual tool trajectory above and avoid repeating these prior failed attempts:",
    ]
    if recent_failures:
        for idx, entry in enumerate(recent_failures, 1):
            pitfall_lines.append(
                f"{idx}. [model={entry.get('model')} step={entry.get('step')} fp={entry.get('fingerprint')}] "
                f"{entry.get('error_excerpt')}"
            )
    else:
        pitfall_lines.append("1. Prior model stalled or failed verification without converging.")
    pitfall_lines.append("Synthesize the root-cause fix directly using permitted tools.")

    cleaned.append({
        "role": "user",
        "content": "\n".join(pitfall_lines),
    })
    return cleaned
