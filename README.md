# Antigravity CC Switch Router Plugin Bundle (`v1.4.0`)

零第三方依赖（纯 Python 标准库）的 **Google Antigravity 标准五件套插件包（Plugin Bundle）**：放入 `~/.gemini/config/plugins/ccswitch` 单一目录即可统一启停 **MCP Server + Skills + Rules + `#ccswitch` 零 Token 秒查 Hook + 专用协调子代理（Agents）**。

将本机 **[CC Switch](https://github.com/farion1231/cc-switch) 本地路由**（`127.0.0.1:15721`）与 **OpenAI Codex CLI** 封装为原生工具集，针对 **`DeepSeek-V4.1-Flash`（`deepseek-flash`）** 内置四层冻结前缀缓存池与 `G0~G3` 离散变速箱，并通过原生 **MCP Apps（SEP-1865 + `com.google.antigravity/ui`）** 提供侧边栏监控大屏与聊天内联卡片双视图。

---

## 标准五件套目录结构

```text
ccswitch/
├── plugin.json                      # 插件清单 (v1.4.0)
├── mcp_config.json                  # [1/5] MCP Server 配置 (支持 ${PLUGIN_ROOT} & ${PLUGIN_DATA})
├── hooks.json                       # [2/5] 根目录生命周期 Hook 注册 (PreInvocation)
├── hooks/
│   └── ccswitch_hook.py             #       #ccswitch 双模本地只读秒查 / 预检注入脚本
├── rules/
│   └── AGENTS.md                    # [3/5] 极简常驻派单与 KV 缓存保卫纪律 (<1.5KB)
├── skills/
│   └── ccswitch-router/SKILL.md     # [4/5] 按需渐进式加载的完整编排手册
├── agents/
│   └── ccswitch-dispatcher.md       # [5/5] 独立上下文多批次派单协调子代理
├── server/
│   ├── ccswitch_mcp.py              # 多线程 Stdio MCP 服务端 + 原生 MCP Apps 资源服务
│   └── deepseek_scheduler.py        # 四层冻结语料池、G0-G3 变速箱与主从工单执行器
└── ui/
    ├── monitor.html                 # 侧边栏实时监控台 (aux_pane / global)
    └── card.html                    # 聊天流内联紧凑状态摘要卡 (inline MCP App)
```

---

## 核心特性

1. **原生双视图 MCP Apps（`SEP-1865` & `com.google.antigravity/ui`）**
   - **右侧边栏实时监控台（`ui://ccswitch/monitor.html`）**：支持 `aux_pane`（开启 `hideFloatingComposer: true` 防底部遮挡）与左侧 `global` 双入口；支持点击任务卡片上的 **「附加至提问」**（调用宿主 `ui/update-model-context` 直接在输入框生成原生 Context Pill）、**「主控复盘」**（`ui/message`）以及 **「打开文件」**（`toggle-aux-pane` 在侧栏并排查看源码）；
   - **聊天内联摘要卡（`ui://ccswitch/card.html`）**：通过 `ccswitch_status_card` 在对话流中直接渲染紧凑状态卡（路由在线状态、闲时 5 折窗口、KV 命中率进度条与一键打开侧栏按钮）；
   - 状态持久化自动优先绑定宿主分配的 `${PLUGIN_DATA}/ccswitch_live_state.json`。
2. **`#ccswitch` 本地预检与状态快查 Hook（`PreInvocation`）**
   - **状态快查模式**：在聊天框直接输入 `#ccswitch`（或 `#ccswitch status` / `#ccswitch kv`），本地 Hook 在 `<200ms` 内直探端口、五折闲时时钟与累计 KV 命中率，通过 `metadata.user_markdown` 即时输出本地快照表并联动渲染交互式内联摘要卡；
   - **带任务前置预检模式**：输入 `#ccswitch <任务指令>` 时不终止回合，自动向主控注入当前在线通道与计费窗口快照，省去首轮探路调用。
3. **`DeepSeek-V4.1-Flash` 四层前缀冻结池与 `G0~G3` 离散变速箱**
   - **`Index 0` Canonical JSON 工具冻结 + 本地 `tool_allowlist` 拦截**；
   - **`Layer 2` 冷热度分层 + `git show HEAD` 脏文件无损隔离 + `295,936` 像素 ViT 分辨率校验**；
   - **`Anchor-Then-Burst` 两阶段并发预热栅栏** + 多步生命周期 `4.08x` 临界路由（$L_{\text{prefix}} > 4.0816 \times \mathbb{E}[K] \times \Delta T_{\text{cot, step}}$）；
   - **无损 `role="tool"` 尾部收敛督导**（避免误触发 `drop_thinking` 清空推理草稿）+ 连续报错自动 `G2 -> G3` 熔断升档。

---

## 提供的 MCP 工具

| 工具名称 | 功能说明 |
| :--- | :--- |
| `ccswitch_open_monitor` | 在右侧辅助边栏打开或刷新 **「CC Switch 监控台」** 实时大屏（`aux_pane`） |
| `ccswitch_status_card` | 在聊天流内直接嵌入紧凑 **「CC Switch 状态摘要卡」**（Inline MCP App） |
| `ccswitch_corpus_snapshot` | 构建/预热/管理 `Layer 2` 冷热度分层冻结语料快照（含 Git 脏文件隔离与 ViT 像素审计） |
| `ccswitch_dispatch_subagent` | **主从子代理工单执行器**：支持单工单或 `Anchor-Then-Burst` 并发工单簇、`tool_allowlist` 与 `G0~G3` 变速 |
| `ccswitch_list_models` | 获取 CC Switch 模型列表；传 `check_availability=true` 可并发测活在线通道 |
| `ccswitch_chat` | 单轮顾问问答（支持 `gear`、`corpus_snapshot_id`、`file_paths` 与 KV 遥测） |
| `ccswitch_panel` | 并发请求 2～5 个模型会诊（绑定 `corpus_snapshot_id` 时自动先执行预热栅栏） |
| `ccswitch_explore_codebase` | **只读自主代码翻阅代理**（搭载 `G0~G3` 变速箱与无损 `tool` 尾部收敛督导） |
| `ccswitch_codex_exec` | **Codex 工具链托管**：调用本机 `codex exec`（默认 `auto-review` 自动审查沙盒） |

---

## 安装与更新方法

### 方式一：一键脚本安装（自动锁定本机 Python 绝对路径，推荐）

```powershell
# Windows (PowerShell)
git clone https://github.com/Purapura-pp/antigravity-ccswitch-plugin.git
cd antigravity-ccswitch-plugin
.\install.ps1
```

```bash
# macOS / Linux
git clone https://github.com/Purapura-pp/antigravity-ccswitch-plugin.git
cd antigravity-ccswitch-plugin
chmod +x install.sh && ./install.sh
```

### 方式二：零脚本直放插件目录（本机 `python` 已在系统 PATH 中时）

直接克隆至 `~/.gemini/config/plugins/ccswitch`，Antigravity 会自动发现并加载目录内的五件套组件。更新后可在右上角 `...` -> **MCP Servers** 中重启 `ccswitch` 生效。

---

## License

[MIT](./LICENSE)
