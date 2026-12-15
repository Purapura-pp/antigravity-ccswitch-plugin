# CC Switch v1.5.0 5-Model Whitelist, Unidirectional Escalation & KV Cache Rules

- **Skill-First & 5-Model Whitelist Only**:
  - Before invoking `ccswitch_ccswitch` MCP tools (`ccswitch_dispatch`, `ccswitch_corpus_snapshot`, `ccswitch_panel`, `ccswitch_explore_codebase`, `ccswitch_codex_exec`), load the `ccswitch-router` skill (`SKILL.md`) once. Never use raw `curl` or ad-hoc terminal scripts to hit `127.0.0.1:15721`.
  - External routing is physically locked to **5 Whitelisted Models**: `deepseek-v4-flash` (alias `deepseek-flash`, `Rank 10`), `gpt-6.2-sol` (`Rank 30`), `gpt-6-astra` (`Rank 40`), `gpt-6.2-astra` (`Rank 50`), and `gpt-6.3-astra` (`Rank 55`). Never pass non-whitelisted gateway slugs.
- **Strict Unidirectional Escalation & Two-Stage Host Handover (`final_rank >= initial_rank`)**:
  - When `ccswitch_dispatch` returns `"ESCALATE_TO_ANTIGRAVITY_FAST_SUBAGENT"` (`Rank 20`, eligible ONLY from `Rank 10` multi-step/multimodal tickets), invoke `invoke_subagent(Model="flash")` carrying `resume_context`. If host `flash` quota is exhausted, re-call `ccswitch_dispatch` with `allow_host_rank20=False` and `resume_context` to jump upward to `Rank 30+`. **Never route `Rank >= 30` tickets to `Model="flash"`.**
  - When `ccswitch_dispatch` returns `"ESCALATE_TO_ANTIGRAVITY_HIGH_SUBAGENT"` (`Rank 60`), invoke `invoke_subagent(Model="pro")` (or `"inherit"`). **If high-tier subagent quota is exhausted, NEVER downgrade to `Model="flash"`—execute directly as Master Self.** On `"ESCALATE_TO_MASTER_SELF"`, complete the remaining 1–2 steps directly from `resume_context`.
- **4-Layer KV Prefix-Cache Defense (`deepseek-v4-flash`)**:
  - For 2+ parallel `deepseek-v4-flash` tickets over a shared `>32K` workspace, build/reuse a 3-tier stratified Layer-2 snapshot via `ccswitch_corpus_snapshot` (`Anchor-Then-Burst`) and pass active edits via `working_tree_overrides` / `dirty_files`.
  - Keep Layer-0 tool schemas frozen; restrict permissions via `execution_guard.tool_allowlist`, and obey `WarmPoolRegistry` (`4.08x * M_queued * E[K]` break-even lock to `G2`).
- **Context Isolation & Zero Plaintext Secrets**: Delegate large multi-batch audits (>4 tickets) to `ccswitch-dispatcher`. Never ask for API keys in chat (`PROXY_MANAGED`). Use `ccswitch_open_monitor` (`aux_pane`) or `ccswitch_status_card` for live telemetry.
