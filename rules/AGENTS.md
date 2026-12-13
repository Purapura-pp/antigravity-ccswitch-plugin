# CC Switch & DeepSeek-V4.1-Flash Dispatch Rules

- **Skill-First Routing**: Before invoking `ccswitch_ccswitch` MCP tools (`ccswitch_dispatch_subagent`, `ccswitch_corpus_snapshot`, `ccswitch_panel`, `ccswitch_explore_codebase`, `ccswitch_codex_exec`), load the `ccswitch-router` skill (`SKILL.md`) once. Never use raw `curl` or ad-hoc terminal scripts to hit `127.0.0.1:15721` when `ccswitch` MCP tools are available.
- **KV Prefix-Cache Defense (`deepseek-flash`)**:
  - When dispatching 2+ parallel `deepseek-flash` (`DeepSeek-V4.1-Flash`) tickets over a shared workspace, build or reuse a stratified Layer-2 snapshot via `ccswitch_corpus_snapshot` first (`Anchor-Then-Burst`) rather than firing unanchored cold requests.
  - Keep Layer-0 tool schemas frozen; restrict per-ticket permissions exclusively via `tool_allowlist`, and let the `G0`–`G3` quantized gearbox (`4.08x` break-even rule) lock shared long-prefix pools to `G2`.
- **Context Isolation**: For large multi-batch audits (>4 tickets or multi-module reviews), delegate orchestration to the `ccswitch-dispatcher` subagent via `invoke_subagent` so only verified `evidence_anchors` and patch paths return to the main conversation.
- **Zero Plaintext Secrets & Native MCP Apps**: Never ask the user to paste API keys in chat (`PROXY_MANAGED` via local CC Switch). Use `ccswitch_open_monitor` for the live side-pane dashboard (`aux_pane`) or `ccswitch_status_card` for a compact inline status card.
