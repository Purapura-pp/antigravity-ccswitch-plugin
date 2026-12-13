# Antigravity CC Switch Router Plugin (`v1.3.0`)

零第三方依赖（纯 Python 标准库）的 **Google Antigravity** 插件：将本机 **[CC Switch](https://github.com/farion1231/cc-switch) 本地路由**（默认 `http://127.0.0.1:15721/v1`）与 **OpenAI Codex CLI 工具链**封装为原生 MCP 工具集，针对 **`DeepSeek-V4.1-Flash`（`deepseek-flash`）** 内置**四层冻结前缀缓存池、`G0~G3` 离散推理变速箱与主从子代理工单执行器**，并配备 **右侧边栏实时监控台（MCP App）** 实时追踪 KV 缓存健康度与子代理动作流。

---

## 核心特性

- **零依赖开箱即用**：服务端完全基于 Python 3 标准库实现多线程 MCP Stdio 协议，无需任何 `pip` 或 `npm` 依赖；前端面板为离线单文件 HTML，自动适配 Antigravity 亮/暗主题。
- **`DeepSeek-V4.1-Flash` 四层前缀冻结栈与 `Anchor-Then-Burst` 预热栅栏（`v1.3.0` 新增）**：
  - **`Index 0` 物理冻结 + 权限后置**：全量工具表按 Canonical JSON 字典序固化在 `Layer 0`（`FROZEN_TOOLS_HASH` 恒定不变），具体子工单权限通过本地执行器 `tool_allowlist` 硬拦截，杜绝动态删改 `tools` 引发的 KV 缓存雪崩；
  - **冷热度分层与 Git 脏文件无损隔离**：`Layer 2` 按 `TIER_0_COLD`（文档/手册/头文件/配置）$\rightarrow$ `TIER_1_WARM`（干净源码）分层字典序排列并对齐 64-Token 块边界；正在修改的 Git 脏文件在 `Layer 2` 自动保留 `git show HEAD:<path>` 干净基线，将工作区实时改动摘入 `Layer 3` `[LIVE_WORKING_TREE_OVERRIDES]`，**边改代码边测也能锁住 95%+ 基线 KV 缓存**；
  - **原生视觉分辨率护栏**：纯标准库解析静态参考图宽高，自动校验 V4.1 ViT 特征下限（`min_pixels = 295,936`，约 `544×544`）；
  - **两阶段并发预热栅栏（`Anchor-Then-Burst`）**：多工单并发扇出前自动先发 1 条 `max_tokens=1` 预热锚点请求落盘，避免冷语料并发踩踏。
- **`G0~G3` 离散推理变速箱与多步 `4.08x` 缓存保卫方程（`v1.3.0` 新增）**：
  - 内置多步生命周期临界判定 $L_{\text{prefix}} > 4.0816 \times \mathbb{E}[K] \times \Delta T_{\text{cot, step}}$，长前缀共享池自动锁死在 `G2` 防止改档击穿 50 倍价差缓存；
  - 双协议方言适配（`wire_dialect="openai_compat"` 字符串枚举 vs `"vllm_native"` 连续整数 `25/75/100`）+ 严格网关参数自动降级重试；
  - **无损 `tool` 尾部督导 & 显式阶段切换 GC**：倒数 2 步收敛提示直接追加在 `role="tool"` 返回末尾（避免中段 `role="system"` 误触发 `encoding.py` 的 `drop_thinking` 清空前序推理草稿）；跨阶段独立验证时才显式注入中段 `system` 锚点回收思考链；
  - **连续报错状态机熔断升档**：同一工具报错连续出现 2 次立即熔断，自动从 `Layer 2` 干净锚点升档至 `G3` 重试，并剥离冗余中间日志仅向主控回传紧凑结构化 `Result Envelope`。
- **侧边栏实时监控台（`CC Switch 监控台` MCP App）**：
  - 实时展示 **DeepSeek UTC 闲时 5 折 / 高峰计费窗口**、全局与单卡 **KV 缓存命中率**（`<50%` 自动触发中转号池轮询告警）、`G0~G3` 档位与升档徽章、网关剥离思考链兼容标记，以及一键在侧边栏打开子代理正在读取的源码文件。

---

## `G0 ~ G3` 离散档位路由表

| 档位 | 模式与思考预算 | 采样与配额护栏 | 缓存池策略 | 适用场景 |
| :--- | :--- | :--- | :--- | :--- |
| **`G0`** | `thinking=disabled` (`none`) | `temp=1.0, top_p=1.0, max=16K` | 独立无推理直出池 | 日志清洗、JSON 结构转换、纯格式抽取 |
| **`G1`** | `thinking=enabled`, `low` (`25`) | `temp=1.0, top_p=0.95, max=64K` | 仅限短前缀（$\le 4.08\times$ 阈值） | 单文件小补丁、简单核对、短上下文快问快答 |
| **`G2`** | `thinking=enabled`, `high` (`75`) | `temp=1.0, top_p=0.95, max=64K` | **长前缀共享语料默认锁死档** | 仓库级代码追踪、跨文件审查、多轮 ReAct 分析 |
| **`G3`** | `thinking=enabled`, `max` (`100`) | `temp=1.0, top_p=0.95, max=128K` | 疑难根因与熔断升档池 | 并发竞态/死锁定位、复杂状态机推导、`G2` 熔断接管 |

---

## 提供的 MCP 工具

| 工具名称 | 功能说明 |
| :--- | :--- |
| `ccswitch_open_monitor` | 在右侧辅助边栏打开或刷新 **「CC Switch 监控台」** 实时面板 |
| `ccswitch_corpus_snapshot` | 构建/预热/管理 `Layer 2` 冷热度分层冻结语料快照（支持 Git 脏文件自动隔离与 ViT 像素审计） |
| `ccswitch_dispatch_subagent` | **主从子代理工单执行器**：支持单工单或 `Anchor-Then-Burst` 并发工单簇、`tool_allowlist`、`G0~G3` 变速与精简信封回包 |
| `ccswitch_list_models` | 获取 CC Switch 暴露的模型列表；传 `check_availability=true` 可并发测活在线通道 |
| `ccswitch_chat` | 单轮顾问问答（支持 `gear`、`corpus_snapshot_id`、`file_paths` 与 KV 遥测） |
| `ccswitch_panel` | 并发请求 2～5 个模型进行多模型会诊（绑定 `corpus_snapshot_id` 时自动先执行预热栅栏） |
| `ccswitch_explore_codebase` | **只读自主代码翻阅代理**（已升级搭载 `G0~G3` 变速箱与无损 `tool` 尾部收敛督导） |
| `ccswitch_codex_exec` | **Codex 工具链托管**：调用本机 `codex exec`（支持 `auto-review` / `read-only` / `workspace-write`） |

---

## 安装与更新方法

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

安装或更新后，可在 Antigravity 右上角 `...` -> **MCP Servers** 中重启 `ccswitch` 立即加载最新工具。

---

## License

[MIT](./LICENSE)
