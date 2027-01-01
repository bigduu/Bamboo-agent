# 班布 Bamboo

**班布是用 Rust 编写的高性能 AI 智能体运行时。** 让个人助手管理日常待办，跨会话跟进项目。

[快速开始](#开始使用) · [Supervisor 演示](#supervisor) · [功能介绍](#功能介绍) · [评测](#评测) · [参与贡献](#参与贡献) · [English](./README.md)

- **分工与验收。** 在会话里用 Agent Team 分头检查，让 Supervisor 汇总多个会话的结果。
- **接续工作。** 恢复对话、查回历史原文，或用简牍保存项目决定，供后续会话检索。
- **自选模型与权限。** 接入 MCP 服务，使用浏览器，或连接 Nova 操作桌面。

## 性能一览

| 本地评测 | 实测结果 |
| --- | --- |
| [CLI 冷启动](#cli-启动) | 发出首个任务请求 **13.44 → 3.51 秒**，缩短 **73.9%** |
| [CLI 完整任务](#cli-启动) | 进程退出 **19.80 → 9.79 秒**，缩短 **50.6%** |
| [Terminal-Bench 2.1](./docs/benchmarks/terminal-bench-2.1-2026-11-15/README.md) | 本地子集通过 **60/78**，含超时后通过验证的 9 题 |

CLI 数据为在 `dev` 上用 DeepSeek V4.1 Flash 跑 12 组配对任务的中位数。每次使用全新数据目录，两个本地 release 构建各通过 12/12。冷启动计时到本地网关收到任务为止，不含等待首个 token 的时间。

## Supervisor

**Personal Bot（个人助手）** 沿用默认 Supervisor 会话和原来的聊天记录。可以直接让它起草消息、查[个人日程](./docs/supervisor-identity.md#personal-bot)，或试试这样交代一件事。

> 我在等小林的报价。明天上海时间上午 10 点提醒我跟进，先在这里帮我写两句询问进度的话。

助手可以把这件事记到个人 Ledger 里，设好一次提醒。你可以接着说“改到下午两点提醒”“已完成”或“取消”。记下在等谁回复，不会自动监听收件箱或发出草稿。

要持续跟进，打开 **简报与主动跟进**。可以设置早晚简报，也可以说“帮我盯着 Windows 验收工单，能复核时告诉我”。核对目标和信息来源后，点 **允许并开始跟进**。退出 Bamboo 后检查随即停止，重新打开要点 **恢复检查**，错过的简报不补发。详情见[跟进范围与限制](./docs/supervisor-identity.md#briefs-and-follow-ups)。

在项目经理会话或工单看板里打开 **项目目标**，写下目标和验收标准。默认只跟进进度。勾选 **允许自动派工** 后，经理才可以启动范围内符合条件的就绪工单。个人助手的 **项目报告** 汇总进展和需要你处理的问题。重启后默认按项目手动恢复。使用独立服务器时，所有者可以通过 [API](./docs/guides/API.md#project-manager-goals) 为指定目标授权限时恢复只读检查。派工仍需手动恢复。参见[项目经理的跟进范围](./docs/supervisor-identity.md#project-manager-goals)。

对开启 `goal.ready_from.verify_results=true` 的只读任务图，可以提前授权更正。例如在 `ready_from` 内填写 `"rework":[{"id":"F","message":"改用修订后的数量 12。"}]`。首轮结果到齐后，Host 向原 Worker 发送一次指令，随后刷新受影响的下游。只可指定没有前置依赖的输入项。没有授权更正时省略该字段。

若允许工单 H 在格式错误时重试一次，在开启验收的 `ready_from` 内添加 `"repair_format":["H"]`。Worker 返回算式或说明文字时，Host 会在派发下游前请原 Worker 只返回整数。仅可选择 `sum_i64` 或以规范整数为目标的 `exact=` 工单。请排除禁止重试的工单及已指定业务更正的工单。格式正确但数值错误时不会触发格式重试。

需要分工时，也可以在同一段对话里交办项目任务。

> 检查「项目名」的候选版本「提交号」。目标不明确时先问我。一个会话跑构建，另一个照着安装指南走一遍。把日志和遗漏的步骤交给我，由我决定是否发布。

![流程示意。Supervisor 分派两项检查，汇总构建日志和遗漏的配置步骤，交给用户复核。](docs/demos/supervisor-zh.svg)

默认 Supervisor 可以协调当前用户在本实例中的项目和会话。执行会话各自使用自己的工具和权限。你可以查看待审批项，追问缺失的证据，再决定是否验收。

**[动手体验分工与审批](https://bigduu.github.io/Pavilion/tour/?lang=zh)** · 在浏览器模拟环境中分派两个子代理，补上缺失的封面，再决定是否允许执行 `npm test`。

[打开默认 Supervisor](./docs/guides/API.md#open-the-default-supervisor) · [查看会话历史](./docs/guides/supervisor-current-user-history.md) · [双项目恢复测试](./docs/testing/test-groups.md#two-project-recovery)

<details>
<summary>用本地 Supervisor 试试这个任务</summary>

选一个你已在班布中登记的项目，把上面的项目名和提交号换成实际值。同名项目请补上登记的工作区路径。将提示词保存为班布源码目录下的 `task.txt`。脚本不会根据当前目录选择目标项目。

在班布源码目录使用 Node.js 22 或更高版本，检查运行在 `127.0.0.1:9562` 的班布或菩提服务。服务需已配置模型，并允许该客户端以本地所有者身份访问。脚本不会登录或使用浏览器的 Cookie。

```sh
node scripts/bamboo-task.cjs inspect
```

只有输出中 `mutations_supported` 为 `true` 时才继续。这项检查仅确认兼容性。若为 `false`，请使用[兼容的服务](./docs/guides/SUPERVISOR_TASK_CLI.md#compatibility-and-access)。下一步将提交真实任务，可能产生模型费用。

```sh
node scripts/bamboo-task.cjs submit --supervisor --prompt-file task.txt --watch --include-output
```

回执表示提交已被接收。请回到会话检查结果。若[监听超时](./docs/guides/SUPERVISOR_TASK_CLI.md#status-visible-output-and-events)，先确认进度，避免重复提交。

</details>

## 开始使用

### 安装

从[最新 GitHub 发布版](https://github.com/bigduu/Bamboo-agent/releases/latest)下载对应平台的可执行文件。

| 平台 | 预编译程序 |
|---|---|
| macOS | [Apple Silicon](https://github.com/bigduu/Bamboo-agent/releases/latest/download/bamboo-aarch64-apple-darwin) |
| Linux | [x64](https://github.com/bigduu/Bamboo-agent/releases/latest/download/bamboo-x86_64-unknown-linux-gnu) · [ARM64](https://github.com/bigduu/Bamboo-agent/releases/latest/download/bamboo-aarch64-unknown-linux-gnu) |
| Windows | [x64](https://github.com/bigduu/Bamboo-agent/releases/latest/download/bamboo-x86_64-pc-windows-msvc.exe) · [ARM64](https://github.com/bigduu/Bamboo-agent/releases/latest/download/bamboo-aarch64-pc-windows-msvc.exe) |

将文件重命名为 `bamboo`（Windows 上用 `bamboo.exe`），放入 `PATH` 中的目录。在 macOS 或 Linux 上，用 `chmod +x bamboo` 赋予执行权限。

使用 Node.js 22.14 或更高版本时，可通过 [npm](./npm/README.md) 安装。已有 Rust 工具链时，也可以用 Cargo。任选一种方式即可。

```sh
npm install --global @bigduu/bamboo-agent
# 或
cargo install bamboo-agent --locked
```

### 运行第一个任务

首次使用时，在配置引导中选择提供方并填写 API 密钥。使用内置 OpenAI 地址的新账户默认选择 `gpt-6.3-astra`。要选择账户可用的其他模型，可运行 `bamboo init --model YOUR_MODEL_ID`。

```bash
bamboo init
```

进入一个在 README 中写明测试命令的项目目录，运行下面的命令。

```sh
bamboo -p "读 README.md，只返回测试命令。"
```

![班布启动会话、读取 README.md，返回测试命令。](docs/demos/cli-zh.svg)

*动画回放了班布 CLI 2026.12.21 的部分事件。本地测试接口请求读取示例文件，班布实际读取了文件，接口再按预设返回答案。*

示例项目返回了 `python3 -m unittest discover -s tests`。想在脚本里跟踪工具调用和最终结果，给命令加上 `--stream-json`。只需要一个结果对象时，用 `--json`。

在配置模型之前，也可以用 `bamboo -p "ping" --echo` 检查本地通信。这条命令不会调用模型。[CLI 指南](./docs/guides/GETTING_STARTED.md#a-headless-one-shot-fastest-way-to-see-it-work) · [自定义模型配置](./docs/config-reference.md#choosing-a-provider-and-model)

### 在终端继续工作

在交互终端运行 `bamboo tui`。默认本地服务不可用时，班布会询问是否启动。按 `Ctrl+P` 查找会话，按 `Ctrl+O` 选择模型和推理强度，按 `F1` 查看[快捷键](./docs/tui-keybindings.md)。

## 功能介绍

### 怎样分工

| 你需要什么 | 怎么做 |
| --- | --- |
| 在同一次对话中交叉核对 | 用 [Agent Team](./docs/guides/API.md#多批任务如何使用-agent-team) 把独立检查分给子代理。下一批任务可以继续交给原来负责的成员。 |
| 持续跟进多个独立会话 | 把目标交给 [Supervisor](#supervisor)。它可以跟进当前用户的工作，各会话保留自己的历史。 |
| 管理有先后依赖的交付 | 把[项目工作](./docs/guides/PROJECT_WORK_BOARD.md)拆成工单，设置依赖，检查产物并[验收提交](./docs/guides/TICKET_CONTROLS.md)。派发受宿主策略和可用执行容量限制。 |

需要在其他环境执行时，可以配置[远端执行节点](./docs/README.md#remote-sub-agents)，也可以选用 Claude Code 或 Codex 等[外部执行器](./docs/config-reference.md#sub-agents--external-cli-executors)。

多台机器共用一个资源池时，可以[分别限定每台机器允许的权限模式](./docs/config-reference.md#permission-limits-for-remote-workers)。Bamboo 会先筛选符合要求的机器，再按执行槽位的占用比例分配任务。
把角色绑定到[指定集群](./docs/config-reference.md#restrict-a-pool-to-a-cluster)后，可以在线调整哪些已授权的 Worker 能接收新任务。

### 让任务持续推进

- **继续对话，随时补充要求。** 用 `bamboo -s SESSION_ID -p "再查一下失败的测试。"` 接续已保存的会话。运行中可[追加指令](./docs/session-guidance.md)，在下一次模型调用前或本次运行结束后处理。长对话中，默认上下文策略允许智能体从[本地历史](./docs/architecture.zh-CN.md#会话保存与恢复)查回早先的原文。
- **追踪模型重试。** 设置 `RUST_LOG=bamboo_llm::request=info`，按 `logical_request_id` 汇总日志。HTTP 重试时，同一 `provider_call_id` 下的 `attempt` 递增。恢复调用沿用逻辑请求编号，并记录阶段和原因。`reasoning_effort` 表示请求的推理档位，`service_tier` 来自上游回复。字段缺失或值为未知时，无法据此判断是否降级。
- **管理待办和重复任务。** 在 [Ledger](./docs/guides/API.md#ledger-todos) 确认建议的待办、修改到期时间、推迟提醒或标记完成。用[定时任务](./docs/config-reference.md#schedules-schedulesjson)安排周期性工作，用[工作流](./docs/guides/WORKFLOW-DEFINITION-AUTHORING.md)复用操作步骤。
- **记住项目决定。** 让[简牍](#本地记忆)保存项目约定，以后换个会话也能检索。项目记忆需要绑定项目，自动召回可按需开启。

### 工具与权限

- **工作区。** 读写文件、搜索代码、查看图片、执行命令。通过[权限模式](./docs/config-reference.md#permissions)控制哪些操作可以自动执行。模型提供方和远程工具可能收到任务上下文。
- **网页和桌面。** 处理网页时可用浏览器工具。后端支持时，每次调用传入 `"instance":"isolated"` 即可使用[独立的无头浏览器](./browser-runtime/README.md#isolated-browser)。操作原生窗口时，明确请求连接 [Nova 桌面服务](#使用-nova-启动桌面应用)。macOS 还需单独准备 Nova.app 并授予相应系统权限。
- **扩展。** 接入 [MCP 服务](./docs/config-reference.md#mcp-servers)，把团队规范写成 [Skills](./docs/skills-and-project-instructions.md)，用[钩子](./docs/lifecycle-hooks.md)自动执行指定步骤。

`dev` 分支默认在启动后检查官方插件版本。在支持的平台上，首次主动读写记忆或连接 Nova 时，班布会按需安装对应的签名插件。手动卸载后不会自动重装。[选择按需、预装、后台安装或离线模式](./docs/guides/PLUGINS.md#choose-a-startup-policy)

<details>
<summary>服务运行期间如何处理审批</summary>

使用 `bamboo serve` 时，打开等待审批的会话即可答复。新工具审批等待 15 分钟后，班布会按通知设置提醒一次。满 30 分钟仍未答复，班布只拒绝本次调用并恢复会话。重启不会重置计时。升级前已经在等待的审批仍由你处理。

</details>

## 接入应用

| 需求 | 入口 |
| --- | --- |
| 通过 HTTP 发起对话并接收事件 | 运行 `bamboo serve`，参考 [curl 示例](./docs/guides/GETTING_STARTED.md#b-http-server--curl)和 [API 与 SSE 事件流](./docs/guides/API.md)。带前端的构建还可在 [localhost:9562](http://127.0.0.1:9562) 打开网页对话。 |
| 接入支持 ACP 的编辑器或评测工具 | 用 `bamboo acp` 通过标准输入输出提供 [ACP v1](./docs/guides/GETTING_STARTED.md#evaluate-bamboo-with-harbor)。 |
| 让调度任务与个人会话分开 | [`bamboo acp --isolated`](./docs/guides/GETTING_STARTED.md#isolate-an-acp-job) 沿用已有模型配置，默认使用临时目录。加上 [`--session-dir`](./docs/guides/GETTING_STARTED.md#resume-a-private-acp-session-after-restart) 后，进程重启也能续接私有会话。 |
| 在 Rust 进程中嵌入运行时 | 从 [Rust SDK 示例](./examples/sdk_quickstart.rs)开始。 |
| 连接已有服务 | 使用 [Python、JavaScript、TypeScript、Go 或 Java 客户端](./sdk/)。可通过账号事件流订阅 [Ledger 变更通知](./docs/guides/API.md#ledger-change-notifications)。 |
| 接收消息和追踪请求 | 用 [Magpie](./docs/guides/CONNECT.md) 连接 Telegram 或飞书，用 [OpenTelemetry](./docs/guides/OPENTELEMETRY.md) 追踪请求。 |

## 菩提桌面应用

菩提会自动准备和启动班布，让你在桌面窗口里处理任务。终端安装脚本支持 macOS 13.5 或更高版本的 Apple Silicon Mac，以及使用 APT 的 Linux x64 发行版。

```sh
curl -q --proto '=https' --proto-redir '=https' --tlsv1.2 -fsSL https://bigduu.github.io/Pavilion/install.sh | sh
```

开发中的 [Bamboo 原生桌面版](https://github.com/bigduu/Bodhi-AI/tree/dev/native-macos)也可以使用只包含 API 的引擎。macOS 桌面进程启动时指定同目录的原生浏览器宿主和独立的浏览器存储。浏览器文件选择和确认留在桌面端。缺少配置时，本机受管启动会拒绝继续。现有独立服务和 Bodhi 仍使用各自的启动方式。

[下载菩提](https://github.com/bigduu/Bodhi-AI/releases/latest)

## 评测

### CLI 启动

在一台高负载 M1 Pro 上，我们用 DeepSeek V4.1 Flash 对比了两个本地 release 优化构建。两版处理相同的 12 组模拟账本，轮流先跑，每次都使用全新数据目录。任务只需处理文件。按需安装版启动后在后台检查插件版本，整轮没有安装简牍或 Nova。

| 全新目录 · release 构建 | 发出任务的中位耗时 | CLI 退出的中位耗时 | 严格通过 |
| --- | ---: | ---: | ---: |
| 改动前 · `40433745e` | 13.44 秒 | 19.80 秒 | 12/12 |
| 按需安装 · `875653f07` | **3.51 秒** | **9.79 秒** | 12/12 |

按需安装版在 12 组中都更早发出首个任务请求，每组节省时间的中位数为 **9.46 秒**。计时到本地网关收到任务为止。两版分别发出 36 和 24 次模型请求，60 次均有对应的 OpenCode Go 回执。进程总耗时的变化也包含模型调用差异。

**首次使用插件仍需安装时间。** 在另外两次空缓存测试中，首次写入记忆耗时 33.86 秒，首次连接 Nova 耗时 39.20 秒（Nova.app 已就绪）。预装和离线运行方式见[插件设置](./docs/guides/PLUGINS.md#choose-a-startup-policy)。

[全部 24 次实测](./docs/benchmarks/deepseek-2026-12-27/comparison.csv) · [计时口径和复测步骤](./docs/testing/test-groups.md#default-cli-startup-comparison) · [插件首次使用验证](./docs/testing/test-groups.md#first-use-of-each-plugin)

### 何时值得分工

在相同的 10 组账单和跨表输入上，双成员团队多答对了 1 组，耗时也更长。对于这种小任务，建议先用单会话。

| DeepSeek V4.1 Flash · 本地实测 | 答对 | CLI 耗时中位数 | 总请求数 |
| --- | ---: | ---: | ---: |
| 单会话 | 9/10 | 25.81 秒 | 42 |
| 两名成员分工 | 10/10 | 34.44 秒 | 108 |

Bamboo 2026.12.33，每组只跑一次。只看双方用量完整的 9 对，团队消耗的 token 总数是单会话的 **3.71 倍**，含缓存输入。另一次双项目测试中，班布拦截了过早派发，拒绝错误提交，重启后完成了三项验收。脚本负责调用 Owner API，模型负责选择任务和计算答案。

公开题库本地抽测中，[Terminal-Bench 4.1 的两题和 FrontierHarness v1.1 的四题](./docs/benchmarks/deepseek-2026-12-24/public.csv)均通过了独立验证。每题只跑一次，WAL 题缩短了时限。结果仅适用于列出的题目。

[逐次数据、公开题目与限制](./docs/testing/test-groups.md#interpret-the-deepseek-results) · [双项目恢复流程](./docs/testing/test-groups.md#two-project-recovery) · [复测命令](./docs/testing/test-groups.md#reproduce-the-cli-benchmarks)

### 历史结果与组件性能

| 评测场景 | 实测结果 |
| --- | --- |
| [Nova 在 macOS 上的桌面操作](https://github.com/bigduu/Nova/blob/e308dc8c7f1598ef90a68bef8fae7024ebbadd84/README.zh-CN.md#macos-桌面操作实测) | 六组本地配对测试中，点击发送到创建应用进程的中位耗时从 3.97 秒降至 **0.97 秒**。并行启动有三次低于一秒。任务完成且回复通过核验的次数从 5/6 提升到 6/6。 |
| [Terminal-Bench 2.1 本地子集](./docs/benchmarks/terminal-bench-2.1-2026-11-15/README.md) | 使用 DS Flash high 和自动权限，78 题通过 60 题（76.92%）。其中 51 题正常退出，9 题超时后通过验证。 |
| [在 1,854 个 Rust 文件里做字面量 Grep 搜索](https://github.com/bigduu/Bamboo-agent/pull/3014) | P95 延迟从 2.07–2.35 秒降至 135–140 毫秒。 |
| [从 2 万条模拟消息中读取首页 100 条](https://github.com/bigduu/Bamboo-agent/pull/3663) | 进程内热查询 50 次，P95 从 14.832 ms 降至 **0.143 ms**。含回放的冷读取耗时 60.402 ms，不含模型响应时间。 |

[用 Harbor 评测班布](./docs/guides/GETTING_STARTED.md#evaluate-bamboo-with-harbor)

### 使用 Nova 启动桌面应用

连接 [Nova](./docs/guides/PLUGINS.md#jiandu-and-nova-on-demand) 后，班布会将桌面操作指引提供给模型。例如“先点开始，再点完成”，模型可以按按钮名称提前规划，每次操作后重新读取界面，核对结果再继续。在需要逐步确认的终端会话中，Nova Live 可以用本地 MiniLM 匹配简单请求，并接收班布流式返回的多步计划。

当用户明确要求打开某个应用时，班布可以在 DeepSeek Flash 规划后续步骤的同时启动应用。[12 次实测](https://github.com/bigduu/Nova/blob/e308dc8c7f1598ef90a68bef8fae7024ebbadd84/docs/demos/desktop-task-macos.csv)中，请求准备的中位耗时从 1.41 秒降至 0.70 秒。模型首段输出仍需约 1.7 秒，六次并行启动都早于首段输出。

测试在同一台 Mac 上使用班布开发构建，关闭模型思考，分别操作计算器、词典和 App Store。五组有完整窗口录屏的配对中，窗口首帧的中位耗时从 4.45 秒降至 1.61 秒。五组双方均成功的配对中，最终回复的中位耗时从 10.54 秒降至 9.40 秒。

### 本地记忆

需要中英文语义匹配时，Nova 和简牍可以[共用本地 MiniLM 服务](docs/guides/API.md#share-local-minilm-inference)。该服务默认关闭。

换个会话，班布还能找到上次讨论的项目决定吗？班布通过[简牍](https://github.com/bigduu/Jiandu)在本地保存和检索记忆，再把获准使用的证据提供给模型。我们分别测了能否找到证据，以及证据不足时模型能否避免猜测。

| 简牍独立检索评测 | v0.6.0 | v0.7.0 |
| --- | ---: | ---: |
| LongMemEval-S · 前三条找齐所有标注会话 | 51.7%（243/470） | **73.4%（345/470）** |
| LoCoMo · 前三条找齐所有标注发言 | 39.5%（606/1,533） | 39.5%（606/1,533） |

这些分数衡量简牍的来源检索。[查看评测方法、排除项和复现脚本](https://github.com/bigduu/Jiandu/blob/main/README.zh-CN.md#记忆检索评测)。

班布内置的 `memory` 工具支持通过 `aliases` 为单次 `query` 添加检索词。例如，搜索“极光”时，宿主可以传入 `"aliases": ["aurora"]`。班布会同时检索这两个词，不保存别名，也不自动翻译后续查询。升级后，可在已授权的范围内调用 `rebuild` 刷新旧索引。

<details>
<summary>班布实验 · 记忆里没有答案时，模型会拒答吗？</summary>

在一组固定记忆证据的本地实验中，我们让 Qwen2.5 1.5B 核对问题要求的字段与记录是否一致，并在证据冲突时先核实。正确拒答从 **100/128 提高到 124/128**，有答案时答对的题数从 131/168 降至 130/168。总计从 231/296（78.0%）提高到 254/296（85.8%）。

这是一次实验性提示对比，采用精确匹配评分。296 道合成题中，248 道用于开发，固定提示后另测的 48 道从 34 道答对提高到 41 道。实验没有重新检索，也没有运行完整的工具调用流程，不能代表已发布客户端的整体准确率。

</details>

## 架构

```mermaid
flowchart LR
    Bodhi["菩提桌面应用"] -->|打开| Lotus["Lotus Next 界面"]
    Bodhi -->|管理进程| Bamboo["班布运行时"]
    Lotus <-->|HTTP 和 WebSocket| Bamboo
    Bamboo <-->|记忆插件| Jiandu["简牍"]
    Bamboo -.->|MCP 插件| Nova["Nova 桌面工具"]
    Magpie["Magpie 消息连接器"] -.->|可选接入| Bamboo
```

[班布架构详解](./docs/architecture.zh-CN.md)

### 工具发现

延迟加载的工具一旦变更，模型需要重新发现它才能调用。班布会检查完整定义，包括 OpenAI Responses 可能省略的约束。旧的搜索结果仍可能出现在会话历史中。带有范围限制的 Skill 或工作流结果无法解锁范围更广的工具。

班布在同一条本地会话记录中保存 OpenAI 客户端发现工具的依据，仅向模型发送提供方所需的内容。旧版在校验记录 ID 时可能拒绝新记录，降级前请先备份会话。

## 文档

[从源码构建](./docs/guides/GETTING_STARTED.md#build-from-source) · [配置](./docs/config-reference.md) · [部署](./docs/guides/DEPLOY.md)

## 参与贡献

欢迎一起做班布。你可以分享实际用法、反馈问题、讨论设计，也可以贡献代码、文档、示例或评测结果。

[GitHub Issues](https://github.com/bigduu/Bamboo-agent/issues) · [贡献指南](./CONTRIBUTING.md)

## 许可证

[MIT](./LICENSE) · [第三方声明](./THIRD_PARTY_NOTICES.md) · [Skill Creator (Apache-2.0)](./builtin_skills/skill-creator/LICENSE.txt)
