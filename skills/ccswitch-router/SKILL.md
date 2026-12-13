---
name: ccswitch-router
description: >-
  Invoke external models routed via the user's local CC Switch proxy (127.0.0.1:15721)
  or local Codex CLI toolchain, dispatch DeepSeek-V4.1-Flash (`deepseek-flash`) sub-agents
  with 4-layer frozen KV prefix pools and G0-G3 quantized reasoning gears, and open the
  live side-pane 'CC Switch 监控台' MCP App using ccswitch tools (ccswitch_open_monitor,
  ccswitch_list_models, ccswitch_chat, ccswitch_panel, ccswitch_explore_codebase,
  ccswitch_corpus_snapshot, ccswitch_dispatch_subagent, ccswitch_codex_exec).
---

# CC Switch Router, DeepSeek-V4.1-Flash Prefix-Cache Gearbox & Live Monitor Skill (`v1.3.0`)

Use the `ccswitch` MCP server tools whenever querying models routed via CC Switch
(default `http://127.0.0.1:15721/v1`), dispatching `deepseek-flash` (`DeepSeek-V4.1-Flash`)
sub-agents with high KV cache hit ratios, delegating tasks to local Codex CLI, or opening
the real-time side-pane monitor (`CC Switch 监控台`).

## Tool Selection Guide

1. **`ccswitch_open_monitor`** (Side-Pane Live Dashboard MCP App)
   - Opens or refreshes **「CC Switch 监控台」** in Antigravity's right auxiliary side pane.
   - Displays live UTC 50% off-peak billing status, aggregate & per-card KV cache hit ratio,
     relay key-pool jitter alerts, active Layer-2 frozen corpus pools, `G0~G3` gear badges,
     and real-time file/command traces.

2. **`ccswitch_corpus_snapshot`** (Layer-2 Cold-to-Hot Stratified Frozen Corpus & `Anchor-Then-Burst`)
   - Call `action: "build"` (with `prewarm: true` when fanning out multiple sub-agents) on a
     `workspace_dir` to construct a 64-token-aligned frozen Layer-2 snapshot:
     - **Tier 0 Cold** (docs, specs, headers, manifests) -> **Tier 1 Warm** (clean tracked code);
     - **Git Dirty Isolation**: Modified working-tree files keep their clean `git show HEAD:<path>`
       baseline frozen in Layer 2 (preserving the 100K+ prefix hash across edits) while live edits
       are injected in Layer 3 `[LIVE_WORKING_TREE_OVERRIDES]`;
     - **ViT Pixel Floor Audit**: Validates static reference images against `min_pixels = 295,936` (`~544x544`).

3. **`ccswitch_dispatch_subagent`** (Master–Worker Sub-Agent Protocol + `G0~G3` Gearbox)
   - Dispatches a single ticket (`objective`) or a parallel burst (`tickets: [...]` with automatic
     Two-Phase `Anchor-Then-Burst` pre-warm barrier) and returns stripped high-density Result Envelopes
     (`executive_summary`, `deliverables.unified_diff_path`, `evidence_anchors`, `telemetry.cache_hit_ratio`).
   - **Frozen Layer-0 Tools + Runner `tool_allowlist`**: Full canonical tool table (`list_directory`,
     `search_code`, `read_file`, `git_diff_status`, `propose_patch`) stays frozen at Index 0 while
     permissions are enforced locally by the Runner.
   - **Quantized `G0~G3` Gearbox (`4.08x * E[K]` Multi-Step Cache Defense)**:
     - `G0`: `thinking=False` (`requires_reasoning=false`) for pure extraction/JSON formatting;
     - `G1`: `effort="low"` (`25`) for short-prefix (`<= 4.08x * E[K] * CoT_save`) trivial tasks;
     - `G2`: `effort="high"` (`75`) default & locked gear for shared frozen corpus pools;
     - `G3`: `effort="max"` (`100`) for hard root-cause tasks or auto-escalation after 2 identical faults.

4. **`ccswitch_list_models`** / **`ccswitch_chat`** / **`ccswitch_panel`** / **`ccswitch_explore_codebase`**
   - Single-turn chat, 2–5 model comparison panel, and autonomous read-only codebase review (all
     upgraded in `v1.3.0` to support `gear: "auto"|"G0"|"G1"|"G2"|"G3"`, `corpus_snapshot_id`,
     `wire_dialect`, and KV cache telemetry).

5. **`ccswitch_codex_exec`** (Full Codex CLI Toolchain Delegation)
   - Spawns local `codex exec` (`permission_mode`: `"auto-review"` default, `"read-only"`, or `"workspace-write"`).
