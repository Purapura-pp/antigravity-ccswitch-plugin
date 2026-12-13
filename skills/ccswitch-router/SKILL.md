---
name: ccswitch-router
description: >-
  Invoke external models routed via the user's local CC Switch proxy (127.0.0.1:15721)
  or local Codex CLI toolchain, dispatch DeepSeek-V4.1-Flash (`deepseek-flash`) sub-agents
  with 4-layer frozen KV prefix pools and G0-G3 quantized reasoning gears, and render
  dual-view Native MCP Apps ('CC Switch 监控台' aux_pane & 'CC Switch 状态摘要卡' inline card).
---

# CC Switch Router, DeepSeek-V4.1-Flash Gearbox & Native MCP Apps Skill (`v1.4.0`)

Use the `ccswitch` MCP server tools (or delegate large multi-batch runs to the bundled
`ccswitch-dispatcher` subagent via `invoke_subagent`) whenever querying models routed via
CC Switch (`http://127.0.0.1:15721/v1`), dispatching `deepseek-flash` (`DeepSeek-V4.1-Flash`)
sub-agents, or delegating tasks to local Codex CLI.

## Tool & Surface Selection Guide

1. **Dual-View Native MCP Apps (`SEP-1865` + `com.google.antigravity/ui`)**
   - **`ccswitch_open_monitor`** (`aux_pane` + `global` entrypoints, `hideFloatingComposer: true`):
     Opens or updates **「CC Switch 监控台」** in the right auxiliary side pane. Users can attach
     any finished task card back to the chat composer as a Context Pill (`ui/update-model-context`)
     or trigger main-agent post-mortems (`ui/message`).
   - **`ccswitch_status_card`** (inline conversation MCP App `ui://ccswitch/card.html`):
     Renders a compact `<300px` inline status card directly inside the chat stream showing router
     connectivity, UTC 50% off-peak window, KV cache hit ratio progress bar, and a 1-click button
     to open the side-pane monitor.

2. **`ccswitch_corpus_snapshot`** (Layer-2 Cold-to-Hot Stratified Frozen Corpus & `Anchor-Then-Burst`)
   - Call `action: "build"` (`prewarm: true` before multi-worker bursts) on a `workspace_dir`:
     - **Tier 0 Cold** (docs, specs, headers, manifests) -> **Tier 1 Warm** (clean tracked code);
     - **Git Dirty Isolation**: Modified working-tree files keep their clean `git show HEAD:<path>`
       baseline frozen in Layer 2 while live edits are injected in Layer 3 `[LIVE_WORKING_TREE_OVERRIDES]`;
     - **ViT Pixel Floor Audit**: Validates static reference images against `min_pixels = 295,936` (`~544x544`).

3. **`ccswitch_dispatch_subagent`** (Master–Worker Sub-Agent Protocol + `G0~G3` Gearbox)
   - Dispatches a single ticket (`objective`) or a parallel burst (`tickets: [...]` with automatic
     Two-Phase `Anchor-Then-Burst` pre-warm barrier) and returns stripped high-density Result Envelopes
     (`executive_summary`, `deliverables.unified_diff_path`, `evidence_anchors`, `telemetry.cache_hit_ratio`).
   - **Frozen Layer-0 Tools + Runner `tool_allowlist`**: Canonical tool table (`list_directory`,
     `search_code`, `read_file`, `git_diff_status`, `propose_patch`) stays frozen at Index 0 while
     permissions are enforced locally by the Runner.
   - **Quantized `G0~G3` Gearbox (`4.08x * E[K]` Multi-Step Cache Defense)**:
     `G0` (`thinking=False`), `G1` (`effort="low"` / `25`), `G2` (`effort="high"` / `75`, default &
     locked gear for shared frozen pools), `G3` (`effort="max"` / `100`, hard tasks & stall escalation).

4. **`ccswitch_list_models`** / **`ccswitch_chat`** / **`ccswitch_panel`** / **`ccswitch_explore_codebase`** / **`ccswitch_codex_exec`**
   - Single-turn chat, 2–5 model parallel panel, read-only codebase review, and local `codex exec`
     (`permission_mode`: `"auto-review"` default, `"read-only"`, or `"workspace-write"`).

5. **`#ccswitch` Local Zero-Token `PreInvocation` Hook & `ccswitch-dispatcher` Subagent**
   - Users typing `#ccswitch` (or `#ccswitch status` / `#ccswitch kv`) get a `<200ms` zero-token
     local Markdown status card directly in chat; `#ccswitch <task>` injects live preflight telemetry.
   - For multi-batch orchestration (>4 tickets), invoke the bundled `ccswitch-dispatcher` subagent.
