# Antigravity CC Switch Router Plugin

零第三方依赖（纯 Python 标准库）的 **Google Antigravity** 插件：将本机 **[CC Switch](https://github.com/farion1231/cc-switch) 本地路由**（默认 `http://127.0.0.1:15721/v1`）与 **OpenAI Codex CLI 工具链**封装为原生 MCP 工具集，并内置 **右侧边栏实时监控台（MCP App）** 实时追踪每个外部模型与子代理的执行进度。

---

## 核心特性

- **零依赖开箱即用**：服务端完全基于 Python 3 标准库实现多线程 MCP Stdio 协议，无需安装任何 `pip` 或 `npm` 依赖；前端面板为离线单文件 HTML，自动适配 Antigravity 亮/暗主题。
- **侧边栏实时监控台（`CC Switch 监控台` MCP App）**：
  - 支持从右侧辅助面板 `Plugins > CC Switch 监控台`、顶栏搜索框或左侧全局栏一键打开；
  - 每 1.2 秒无阻塞并发刷新，实时展示所有正在运行与已结束的模型卡片、耗时计时、Token 用量（含思考链 `reasoning_tokens`）以及 `503` 自动渠道回退轨迹；
  - **实时动作流 & 一键看源码**：实时滚动展示自主翻阅代理正在浏览的目录、搜索关键词、读取的文件行号范围（点击卡片步骤旁的 **「打开文件」** 可直接在侧边栏新标签页打开对应源码文件），以及 `codex exec` 实时执行的命令流。
- **上游渠道并发测活与 `503` 自动故障回退**：
  - 一键并发探测中转站各模型通道是否在线（`HTTP 200` vs `HTTP 503 No available channel`）；
  - 未显式锁定模型且默认模型通道返回 `503` 时，自动切换至在线高优通道。
- **分级安全沙盒与 Codex「自动审查」集成**：
  - `ccswitch_explore_codebase`：物理级只读工作区沙盒（防 `../` 越界 + 自动屏蔽 `.env` / 私钥 / 凭证文件）；
  - `ccswitch_codex_exec`：自动发现 PATH 或 Windows Store / macOS 桌面版内置 `codex` 可执行程序，默认采用 `permission_mode="auto-review"`（即 `--approve-for-me` 自动审查 + `workspace-write` 沙盒），绝不开启无沙盒裸奔参数。

---

## 提供的 MCP 工具

| 工具名称 | 功能说明 |
| :--- | :--- |
| `ccswitch_open_monitor` | 在右侧辅助边栏打开或刷新 **「CC Switch 监控台」** 实时面板 |
| `ccswitch_list_models` | 获取 CC Switch 暴露的模型列表；传 `check_availability=true` 可并发测活在线通道 |
| `ccswitch_chat` | 单轮顾问问答 / 代码审查（支持 `file_paths` 直接挂载本地文件，免明文粘贴 API Key） |
| `ccswitch_panel` | 并发请求 2～5 个不同模型进行多模型会诊与方案对比（监控台独立显示每张模型卡片） |
| `ccswitch_explore_codebase` | **只读自主代码翻阅代理**：赋予外部模型 `list_directory` / `search_code` / `read_file` 只读工具循环自主探索项目 |
| `ccswitch_codex_exec` | **Codex 工具链托管**：调用本机 `codex exec`（支持 `auto-review` / `read-only` / `workspace-write`） |

---

## 安装方法

前置条件：
1. 本机已安装 **Python 3.9+**；
2. 已安装并开启 **CC Switch -> 本地路由**（默认监听 `127.0.0.1:15721`）。

### Windows (PowerShell)

```powershell
git clone https://github.com/Purapura-pp/antigravity-ccswitch-plugin.git
cd antigravity-ccswitch-plugin
.\install.ps1
```

### macOS / Linux

```bash
git clone https://github.com/Purapura-pp/antigravity-ccswitch-plugin.git
cd antigravity-ccswitch-plugin
chmod +x install.sh
./install.sh
```

或者直接将本仓库克隆至 Antigravity 全局插件目录 `~/.gemini/config/plugins/ccswitch`。安装或更新后，可在 Antigravity 右上角 `...` -> **MCP Servers** 中重启 `ccswitch` 立即生效。

---

## 自定义端口

如果你在 CC Switch「本地路由」中修改了监听端口（非 `15721`），修改 `~/.gemini/config/plugins/ccswitch/mcp_config.json` 中的环境变量 `CCSWITCH_BASE_URL` 即可：

```json
"CCSWITCH_BASE_URL": "http://127.0.0.1:<你的端口>/v1"
```

---

## License

[MIT](./LICENSE)
