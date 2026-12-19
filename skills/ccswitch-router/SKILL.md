---
name: ccswitch-router
description: >-
  Invoke the 5 Whitelisted external models (`deepseek-v4-flash`, `gpt-6.2-sol`, `gpt-6-astra`,
  `gpt-6.2-astra`, `gpt-6.3-astra`) via local CC Switch (127.0.0.1:15721) over Two-Stage Semantic
  SSE with Rank 10-60 unidirectional escalation, 4-Layer frozen KV prefix pools, WarmPoolRegistry
  G0-G3 gearbox, and dual-view Native MCP Apps ('CC Switch 监控台' & 'CC Switch 状态摘要卡').
---

# CC Switch Router, 5-Whitelist Unidirectional Escalation & 4-Layer KV Gearbox Skill (`v1.5.0`)

Use the `ccswitch_ccswitch` MCP tools whenever dispatching work to external models on local CC Switch (`http://127.0.0.1:15721/v1`) or local Codex CLI.

## 1. 5-Model Whitelist & Unified Rank Matrix (`Rank 10 – Rank 60`)

External channels are physically locked to **5 Whitelisted Models** (any other model ID raises an immediate validation error; non-whitelist channels are hidden in the UI):

| Rank | Model ID | Reasoning Effort Policy | Tactical Role & Watchdog (`TTFT` / `Idle`) |
| :---: | :--- | :--- | :--- |
| **Rank 10** | `deepseek-v4-flash` *(alias `deepseek-flash`)* | `G0`: `disabled` · `G1`: `"low"` · `G2`: **`"high"`** (locked `>=16K`) · `G3`: `"max"` | High-speed scout, `>=16K` shared KV corpus & `>=5`-step ReAct loops (`15s` / `45s` prewarm, `30s` idle). |
| **Rank 20** | Antigravity `4 Hydrogen` / `Neon` (`Model="flash"`) | Host native (`neon_calibrated_rank = 20`) | Built-in low-latency upgrade **strictly for `Rank 10` multi-step (`>=5`) / vision handovers**. **Forbidden for `Rank >= 30`!** |
| **Rank 30** | `gpt-6.2-sol` | `G0`: `"low"` · `G1`: `"medium"` · `G2`: **`"high"`** (strips `temp`/`top_p`/`"none"`) | 1–4 step patch synthesis, multi-file refactor & heterogeneous cross-review (`45s` / `30s`). |
| **Rank 40** | `gpt-6-astra` | Locked **`"ultra"`** (auto-heals `400` -> `"max"`) | 3rd-tier flagship channel-fault backup for `Rank 30` (`75s` / `45s`). |
| **Rank 50** | `gpt-6.2-astra` | Locked **`"ultra"`** (auto-heals `400` -> `"max"`) | 2nd-tier flagship backup for `Rank 40` (`75s` / `45s`). |
| **Rank 55** | `gpt-6.3-astra` | Locked **`"ultra"`** (blocks `"persistent"`) | **Top external flagship & direct target when `Rank <= 30` escalates into Astra on capability faults** (`75s` / `45s`). |
| **Rank 60** | Antigravity `Master Self` / `Argon` (`Model="pro"`) | Host native top tier | Ultimate arbiter after 2 external capability hops, `PAYLOAD_FATAL`, or all external `>= Rank` tripped. |

## 2. Two-Stage Cross-Host Handover Execution Protocol

Because an external MCP server cannot directly invoke Antigravity built-in models, execute returned Handover Envelopes strictly as follows:

1. **`status == "ESCALATE_TO_ANTIGRAVITY_FAST_SUBAGENT"` (`Rank 20`)**:
   - Call `invoke_subagent(TypeName="self", Model="flash", ...)` passing `resume_context` (`objective`, `verified_facts`, `failed_attempts_log`).
   - If the host reports `flash` quota exhaustion or unavailability, re-call `ccswitch_dispatch` with `allow_host_rank20=False` and `resume_context=<envelope.resume_context>` to step upward into external `Rank 30+`.
2. **`status == "ESCALATE_TO_ANTIGRAVITY_HIGH_SUBAGENT"` (`Rank 60`, `remaining_steps >= 3` or `heavy_context_output=True`)**:
   - Call `invoke_subagent(TypeName="self", Model="pro", ...)` (or `"inherit"`).
   - **Zero-Downgrade Rule**: If high-tier subagent quota is exhausted, **NEVER downgrade to `Model="flash"`**—immediately execute the remaining task yourself as **Master Self**.
3. **`status == "ESCALATE_TO_MASTER_SELF"` (`Rank 60`, 1–2 steps remaining or `PAYLOAD_FATAL`)**:
   - Finish the remaining patch/diagnosis directly in the main agent using `resume_context.verified_facts` and `evidence_anchors`.

## 3. Long-Running Multi-Step Heartbeat Continuation (`RUNNING_ASYNC` / `job_id`) & Zero Duplicate Spawns

Antigravity's host MCP client enforces a ~5-minute (`300s`) synchronous RPC ceiling, whereas a 10–16 step `gpt-6.3-astra` codebase audit can run for 8–15 minutes across 30+ file reads:

1. **Direct Dispatch Without Double-Wrapping**: `ccswitch_dispatch` (and `ccswitch_explore_codebase`) IS already an isolated multi-step file-reading ReAct sub-agent runner. For 1–4 tickets, call `ccswitch_dispatch` directly from the main agent instead of wrapping it inside an extra `invoke_subagent(TypeName="self")` layer (reserve `ccswitch-dispatcher` for `>4`-ticket multi-batch orchestration).
2. **`status == "RUNNING_ASYNC"` Means Healthy & Actively Reading Files**:
   - At `~195s` (safely before the `300s` host MCP RPC limit), `ccswitch_dispatch` / `ccswitch_explore_codebase` returns `status: "RUNNING_ASYNC"` (`isError: false`) with `job_id` and `live_progress` (current ReAct round, elapsed time, KV hit ratio, and the exact files/searches just executed).
   - **NEVER interpret `RUNNING_ASYNC` (or a host RPC timeout) as a startup failure, NEVER call `invoke_subagent`, and NEVER launch a second `ccswitch_dispatch` or `ccswitch_chat` for the same task!**
   - Simply call `ccswitch_dispatch(job_id=<envelope.job_id>)` (or `ccswitch_dispatch(list_running_only=True)` if you ever need to check active `job_id`s after an interruption) repeatedly until `status` transitions to `"PASS"`, `"FAIL"`, or `"ESCALATE_*"`.

## 4. Tool Reference

- **`ccswitch_dispatch`** *(compatible alias `ccswitch_dispatch_subagent`)*:
  Accepts `requested_model`, `gear` (`AUTO|G0|G1|G2|G3`), `allow_host_rank20`, `resume_context`, `corpus_snapshot_id`, `execution_guard` (`tool_allowlist`, `max_react_steps=16`, `expected_steps`, `heavy_context_output`, `schedule_policy`), `task_payload` (`objective`, `working_tree_overrides`, `acceptance_criteria`), batch `tickets: [...]`, or async continuation parameters (`job_id`, `sync_wait_s=195`, `list_running_only`, `cancel_job_id`).
- **`ccswitch_corpus_snapshot`**:
  `action: "build" | "prewarm" | "evaluate_compaction" | "list" | "delete" | "clear"`. Freezes 3-tier stratified Layer-2 snapshots (`Manuals/Headers -> Base Libs -> Business Src`) and checks LSM compaction (`remaining_tickets >= L_base / D`).
- **`ccswitch_open_monitor`** & **`ccswitch_status_card`**:
  Render the live v1.5.0 5-Whitelist + Host Takeover telemetry UI (`TTFT ms`, `KV Hit %`, `CoT Load %`, `Err %`, `Esc %`, `Saved USD`, diagnostic capsules, and `[ACTIVE_RUNNING_SUBAGENTS]` digest).
- **`ccswitch_list_models`**, **`ccswitch_chat`**, **`ccswitch_panel`**, **`ccswitch_explore_codebase`**, **`ccswitch_codex_exec`**.
