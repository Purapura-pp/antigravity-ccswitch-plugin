---
name: ccswitch-router
description: >-
  Invoke external models routed via the user's local CC Switch proxy (127.0.0.1:15721)
  or local Codex CLI toolchain, and open the live side-pane 'CC Switch 监控台' MCP App
  using ccswitch tools (ccswitch_open_monitor, ccswitch_list_models, ccswitch_chat,
  ccswitch_panel, ccswitch_explore_codebase, ccswitch_codex_exec). Use whenever the user
  asks to call CC Switch, Codex-routed models, external codebase review, or monitor
  external subagent progress in the sidebar.
---

# CC Switch Router, Codex Toolchain & Live Sidebar Monitor Skill

Use the `ccswitch` MCP server tools whenever querying models routed via CC Switch
(default `http://127.0.0.1:15721/v1`), delegating tasks to local Codex CLI, or
opening the real-time side-pane monitor (`CC Switch 监控台`).

## Tool Selection Guide

1. **`ccswitch_open_monitor`** (Side-Pane Live Dashboard MCP App)
   - Opens or refreshes **「CC Switch 监控台」** in Antigravity's right auxiliary side pane
     (also available directly from the side pane `Plugins >` menu and left global sidebar).
   - Call `ccswitch_open_monitor` when the user wants to watch live model/subagent progress
     in the sidebar, or right before launching multi-step `ccswitch_explore_codebase` /
     `ccswitch_panel` / `ccswitch_codex_exec` tasks if the monitor isn't open yet.

2. **`ccswitch_list_models`**
   - Lists models exposed by CC Switch (`GET /v1/models`) and reports `~/.codex/config.toml`'s default model.
   - Pass `check_availability: true` to concurrently ping and cache online (`HTTP 200`) channels.

3. **`ccswitch_chat`** (Single-turn Advisory)
   - Fast single-turn query; pass `file_paths` when you already know the exact 1–3 files to inspect.

4. **`ccswitch_panel`** (Multi-model Comparison)
   - Concurrently queries 2–5 models with the same prompt. Each model renders as its own
     independent live progress card in `CC Switch 监控台`.

5. **`ccswitch_explore_codebase`** (Autonomous Read-Only Tool Loop)
   - Grants the routed model strictly read-only tools (`list_directory`, `search_code`, `read_file`)
     confined to `workspace_dir`, streaming every directory/search/file read step in real time
     to `CC Switch 监控台` with one-click file opening in the side pane.

6. **`ccswitch_codex_exec`** (Full Codex CLI Toolchain Delegation)
   - Spawns local `codex exec` and streams every executed command live to `CC Switch 监控台`.
   - `permission_mode`: `"auto-review"` (default, passes `--approve-for-me` inside `workspace-write`
     sandbox), `"read-only"` (`-s read-only`), or `"workspace-write"`.
