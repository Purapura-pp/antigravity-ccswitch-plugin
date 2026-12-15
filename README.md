# Antigravity CC Switch Router Plugin Bundle (`v1.5.0`)

零第三方依赖（纯 Python 标准库）的 **Google Antigravity 标准五件套插件包（Plugin Bundle）**：放入 `~/.gemini/config/plugins/ccswitch` 单一目录即可统一启停 **MCP Server + Skills + Rules + `#ccswitch` 零配额查账 Hook + 专用协调子代理（Agents）**。

面向生产级多步子代理（Sub-Agent）调度，内置**外部五模型白名单物理封锁**、**`Rank 10 – Rank 60` 严格单向向上升级与跨宿主两段式交接**、**双阶段单调时钟语义 SSE 看门狗**、**双层滑动窗口熔断器（含单飞 `HALF_OPEN` 与二阶防掺水 `QUALITY_DEGRADED`）**、**四层冻结 KV 缓存栈与 `WarmPoolRegistry`**，以及原生双视图 **MCP Apps（SEP-1865 + `com.google.antigravity/ui`）**。

---

## 标准五件套目录结构

```text
ccswitch/
├── plugin.json                      # 插件清单 (v1.5.0)
├── mcp_config.json                  # [1/5] MCP Server 配置 (支持 ${PLUGIN_ROOT} & ${PLUGIN_DATA})
├── hooks.json                       # [2/5] 根目录生命周期 Hook 注册 (PreInvocation)
├── hooks/
│   └── ccswitch_hook.py             #       #ccswitch 零配额秒查五白名单熔断账本 / 任务预检脚本
├── rules/
│   └── AGENTS.md                    # [3/5] 五白名单封锁、零降级跨宿主交接与 KV 保卫红线
├── skills/
│   └── ccswitch-router/SKILL.md     # [4/5] 按需渐进式加载的 Rank 10-60 编排手册
├── agents/
│   └── ccswitch-dispatcher.md       # [5/5] 独立上下文多批次派单协调子代理
├── server/
│   ├── sse_client.py                # 双阶段语义级 SSE 流式看门狗、参数强制清洗与三桶故障分类
│   ├── circuit_router.py            # 五通道滑窗熔断器、单飞半开探测、单向提权与热移交清洗引擎
│   ├── deepseek_scheduler.py        # 四层冻结语料栈、LSM 基线合并、WarmPoolRegistry 与防失忆 ReAct 执行器
│   └── ccswitch_mcp.py              # 多线程 Stdio MCP 服务端 + 原子账本落盘 + 原生 MCP Apps 服务
└── ui/
    ├── monitor.html                 # 侧边栏五白名单 + 宿主接管实时遥测台 (aux_pane / global)
    └── card.html                    # 聊天流内联紧凑状态摘要卡 (inline MCP App)
```

---

## 核心架构特性（`v1.5.0`）

1. **五大外部白名单与 `Rank 10 – Rank 60` 单向提权拓扑（零降级容忍）**
   - **物理屏蔽非白名单通道**：路由层仅放行 `deepseek-v4-flash`（兼容同槽别名 `deepseek-flash`, `Rank 10`）、`gpt-6.2-sol`（`Rank 30`）、`gpt-6-astra`（`Rank 40`）、`gpt-6.2-astra`（`Rank 50`）、`gpt-6.3-astra`（`Rank 55`）；其余通道物理拦截并在监控台折叠隐藏。
   - **模型专属思考档与采样清洗**：三代 `Astra` 业务单锁死 `"ultra"`（纯官方 API 报 `400` 时零惩罚自愈回退 `"max"`，拦截 `"persistent"`），测活锁死 `"low"`；`Sol` 与 `Astra` 强制剔除 `temperature`、`top_p`、`thinking` 与 `"none"`。
   - **区分通道故障顺延与能力不足跳级**：`Rank 10` 多步循环（$\ge 5$ 步）故障可升入内置 `Rank 20`（`Gemini 4 Hydrogen` / `Neon`，严禁承接 `Rank >= 30` 流量！）；`Rank <= 30` 因编译/工具连续同指纹报错提权进入 Astra 层时，剥离历史 `reasoning_content` 并携带避坑清单**一步直达健康 `gpt-6.3-astra (Rank 55, "ultra")`**；超 2 跳或遇 `PAYLOAD_FATAL` 直达 `Rank 60`（`Pro` 子代理或 `Master Self`，防隐性降级）。
2. **双阶段单调时钟语义 SSE 看门狗与双层熔断器**
   - 基于 `http.client` 与 `time.monotonic()` 区分首字有效语义到达（`TTFT`：`15s / 45s / 75s`，彻底免疫 `: keep-alive` 与空 `delta` 假活）及相邻语义分片空闲（`Chunk Idle`：`30s / 45s`，保障 90s+ 长思考流不断连）。
   - 三桶错误隔离（`CHANNEL_FAULT` / `TICKET_SEMANTIC_FAULT` / `PAYLOAD_FATAL`）、单飞 `HALF_OPEN` 探路锁，以及最近 10 单被动提权率 $\ge 50\%$ 触发的 `QUALITY_DEGRADED` 二阶防掺水熔断。
3. **四层冻结 KV 缓存栈、热池经济学与防失忆闭环**
   - `Layer 2` 三层冷热度字典序排列（`手册/头文件 -> 基础库 -> 业务源码`）+ `git HEAD` 基线冻结 + LSM 合并判据（$N_{\text{rem}} \ge L_{\text{base}} / D$）；
   - `Anchor-Then-Burst` 预热 + `"user"` / `X-Session-Id` 粘性哈希诱导 + 前 3 单均值 `< 50%` 自动标记 `NON_STICKY_KEY_POOL` 转串行；
   - `WarmPoolRegistry`（`300s` TTL）与多工单摊销 `4.08x` 锁档方程，搭配 `OPAQUE_COT_STRIPPED` 自动注入 `<= 40` Token `[STATE]` 进度面包屑与 `role="tool"` 尾部无损收敛督导。

---

## 提供的 MCP 工具

| 工具名称 | 功能说明 |
| :--- | :--- |
| `ccswitch_dispatch` *(别名 `ccswitch_dispatch_subagent`)* | **v1.5.0 主从子代理核心调度器**：支持五态输出信封（含 `Rank 20 / 60` 跨宿主交接）、`Anchor-Then-Burst` 与跨模型热提权 |
| `ccswitch_corpus_snapshot` | 构建/预热/评估合并 `Layer 2` 三层冷热度冻结语料快照（含 LSM `evaluate_compaction` 与 ViT 像素审计） |
| `ccswitch_open_monitor` | 在右侧辅助边栏打开 **「CC Switch 监控台」** 五白名单 + 宿主接管实时遥测面板（`aux_pane`） |
| `ccswitch_status_card` | 在聊天流内直接嵌入紧凑 **「CC Switch 状态摘要卡」**（Inline MCP App） |
| `ccswitch_list_models` | 列出五大白名单通道与已屏蔽通道；传 `check_availability=true` 执行 `G0` SSE 语义 TTFT 测活 |
| `ccswitch_chat` / `ccswitch_panel` | 五白名单单轮问答 / 2～5 模型并行 SSE 会诊 |
| `ccswitch_explore_codebase` | 只读自主代码翻阅代理（运行于双阶段 SSE 与单向提权内核之上） |
| `ccswitch_codex_exec` | 调用本机 `codex exec`（绑定白名单模型，默认 `auto-review` 沙盒） |

---

## 安装与更新方法

```powershell
# Windows (PowerShell)
.\install.ps1
```

```bash
# macOS / Linux
chmod +x install.sh && ./install.sh
```

---

## License

[MIT](./LICENSE)
