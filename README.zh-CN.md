# 班布 Bamboo

[快速开始](#开始使用) · [Supervisor](#supervisor) · [HTTP 和 SDK](#接入应用) · [评测](#评测) · [English](./README.md)

**在终端完成一项任务，或让 Supervisor 协调多个会话。** 班布是用 Rust 编写的智能体运行时。你选择模型和权限，班布负责调用文件、命令和 MCP 工具，在本机保存会话，并实时返回执行进度。

[CLI 启动](#cli-启动) · [何时值得分工？](#何时值得分工) · [用自己的模型复测](./docs/testing/test-groups.md#reproduce-the-cli-benchmarks)

![班布启动会话、读取 README.md，返回测试命令。](docs/demos/cli-zh.svg)

*动画回放了班布 CLI 2026.12.21 的部分事件。本地测试接口请求读取示例文件，班布实际读取了文件，接口再按预设返回答案。*

## 开始使用

### 安装

从[最新 GitHub 发布版](https://github.com/bigduu/Bamboo-agent/releases/latest)下载对应平台的可执行文件。

| 平台 | 预编译程序 |
|---|---|
| macOS | [Apple Silicon](https://github.com/bigduu/Bamboo-agent/releases/latest/download/bamboo-aarch64-apple-darwin) |
| Linux | [x64](https://github.com/bigduu/Bamboo-agent/releases/latest/download/bamboo-x86_64-unknown-linux-gnu) · [ARM64](https://github.com/bigduu/Bamboo-agent/releases/latest/download/bamboo-aarch64-unknown-linux-gnu) |
| Windows | [x64](https://github.com/bigduu/Bamboo-agent/releases/latest/download/bamboo-x86_64-pc-windows-msvc.exe) · [ARM64](https://github.com/bigduu/Bamboo-agent/releases/latest/download/bamboo-aarch64-pc-windows-msvc.exe) |

将文件重命名为 `bamboo`（Windows 上用 `bamboo.exe`），放入 `PATH` 中的目录。在 macOS 或 Linux 上，用 `chmod +x bamboo` 赋予执行权限。

已有 Rust 环境也可以用 Cargo 安装已发布的包。

```bash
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

示例项目返回了 `python3 -m unittest discover -s tests`。想在脚本里跟踪工具调用和最终结果，给命令加上 `--stream-json`。只需要一个结果对象时，用 `--json`。

在配置模型之前，也可以用 `bamboo -p "ping" --echo` 检查本地通信。这条命令不会调用模型。[CLI 指南](./docs/guides/GETTING_STARTED.md#a-headless-one-shot-fastest-way-to-see-it-work) · [自定义模型配置](./docs/config-reference.md#choosing-a-provider-and-model)

## Supervisor

需要几个会话协作时，把目标交给 Supervisor。例如，发布前让一个会话检查构建，另一个核对安装指南。你可以分别查看它们提交的证据，再决定是否验收。

![流程示意。Supervisor 分派两项检查，汇总构建日志和文档中遗漏的配置步骤，交给用户复核。](docs/demos/supervisor-zh.svg)

*流程示例。每个执行会话有各自的权限，提交的结果仍需复核。*

使用 `bamboo serve` 时，打开等待审批的会话即可答复。新工具审批等待 15 分钟后，班布会按通知设置提醒一次。满 30 分钟仍未答复，班布只拒绝本次调用并恢复会话。重启不会重置计时。升级前已经在等待的审批仍由你处理。

[动手试试](https://bigduu.github.io/Pavilion/tour/?lang=zh) · 分派两个子代理，补上缺失的封面，再决定是否允许执行 `npm test`。交互示例在浏览器本地运行。

[Supervisor 的职责](./docs/supervisor-identity.md#model-role-and-thinking-mode) · [Work 操作](./docs/guides/TICKET_CONTROLS.md) · [子代理配置](./docs/config-reference.md#sub-agents--external-cli-executors)

## 接入应用

| 需求 | 从哪里开始 |
| --- | --- |
| 通过 HTTP 提供智能体服务 | 运行 `bamboo serve`，查看 [curl 示例](./docs/guides/GETTING_STARTED.md#b-http-server--curl)或 [API 参考](./docs/guides/API.md)。 |
| 让成员持续跟进同一范围 | 在普通主会话中[分工、继续多批任务并核对交付](./docs/guides/API.md#多批任务如何使用-agent-team)。 |
| 把变更实时推送给客户端 | 通过账号事件流订阅 [Ledger 变更通知](./docs/guides/API.md#ledger-change-notifications)。 |
| 在 Rust 进程里运行智能体 | 参考 [Rust SDK 示例](./examples/sdk_quickstart.rs)。 |
| 用其他语言编写客户端 | 查看 [Python、JavaScript、TypeScript、Go 和 Java SDK](./sdk/)。 |

带前端的版本还可以在 [localhost:9562](http://127.0.0.1:9562) 打开网页对话。你使用的模型服务和远程工具可能收到任务上下文。

## 菩提桌面应用

菩提会自动准备和启动班布，让你在桌面窗口里处理任务。终端安装脚本支持 macOS 13.5 或更高版本的 Apple Silicon Mac，以及使用 APT 的 Linux x64 发行版。

```sh
curl -q --proto '=https' --proto-redir '=https' --tlsv1.2 -fsSL https://bigduu.github.io/Pavilion/install.sh | sh
```

开发中的 [Bamboo 原生桌面版](https://github.com/bigduu/Bodhi-AI/tree/dev/native-macos)也可以使用只包含 API 的引擎。macOS 桌面进程启动时指定同目录的原生浏览器宿主和独立的浏览器存储。浏览器文件选择和确认留在桌面端。缺少配置时，本机受管启动会拒绝继续。现有独立服务和 Bodhi 仍使用各自的启动方式。

[下载菩提](https://github.com/bigduu/Bodhi-AI/releases/latest)

## 评测

### CLI 启动

**经常运行 CLI，建议保留班布的数据目录。** 在[另一组 release 实测](./docs/testing/test-groups.md#release-cli-startup)中，复用已初始化的目录后，发出任务的中位耗时从 34.28 秒降至 7.88 秒。如果专门为一条命令预装插件，计入准备时间后中位耗时为 42.01 秒。

使用全新目录时，默认模式现在会在本地初始化的同时查询缺失插件的版本。我们在高负载的 M1 Pro 上，用 DeepSeek V4.1 Flash 对比了两个本地 release 版本。

| 全新目录，默认设置 | 发出任务的中位耗时 | CLI 退出的中位耗时 | 严格通过 |
| --- | ---: | ---: | ---: |
| 改动前 · `a406e4d16` | 19.82 秒 | 33.12 秒 | 10/12 |
| 并行查询 · `c00b55200` | 23.22 秒 | 39.23 秒 | 10/12 |

两个版本都在相同的两组输入上超时。表中耗时取其余 10 组的中位数。发出任务的耗时从启动进程算到本地网关收到任务请求，不含等待模型回答的时间。逐组比较，新版有 6 组更早发出任务，配对差值的中位数为提前 0.15 秒。**这批数据还不能证明默认冷启动稳定变快。**

首轮用不到简牍和 Nova 时，可以让它们在后台安装。短任务退出时，插件可能还没装完。

```sh
BAMBOO_PLUGIN_STARTUP=background bamboo -p "读 README.md，列出测试命令。"
```

[全部 24 次实测](./docs/benchmarks/deepseek-2026-12-26/comparison.csv) · [计时口径、超时和复测步骤](./docs/testing/test-groups.md#default-cli-startup-comparison)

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

当用户明确要求打开某个应用时，班布可以在 DeepSeek Flash 规划后续步骤的同时启动应用。[12 次实测](https://github.com/bigduu/Nova/blob/e308dc8c7f1598ef90a68bef8fae7024ebbadd84/docs/demos/desktop-task-macos.csv)中，请求准备的中位耗时从 1.41 秒降至 0.70 秒。模型首段输出仍需约 1.7 秒，六次并行启动都早于首段输出。

测试在同一台 Mac 上使用班布开发构建，关闭模型思考，分别操作计算器、词典和 App Store。五组有完整窗口录屏的配对中，窗口首帧的中位耗时从 4.45 秒降至 1.61 秒。五组双方均成功的配对中，最终回复的中位耗时从 10.54 秒降至 9.40 秒。

### 本地记忆

需要中英文语义匹配时，Nova 和简牍可以[共用本地 MiniLM 服务](docs/guides/API.md#share-local-minilm-inference)。该服务默认关闭。

换个会话，班布还能找到上次讨论的项目决定吗？班布通过[简牍](https://github.com/bigduu/Jiandu)在本地保存和检索记忆，再把获准使用的证据提供给模型。我们分别测了能否找到证据，以及证据不足时模型能否避免猜测。

| 简牍独立检索评测 | v0.6.0 | v0.7.0 |
| --- | ---: | ---: |
| LongMemEval-S · 前三条找齐所有标注会话 | 51.7%（243/470） | **73.4%（345/470）** |
| LoCoMo · 前三条找齐所有标注发言 | 39.5%（606/1,533） | 39.5%（606/1,533） |

这些分数衡量简牍的来源检索。班布在支持的平台上自动从 npm 安装已签名的[简牍和 Nova 插件](./docs/guides/PLUGINS.md)。[查看评测方法、排除项和复现脚本](https://github.com/bigduu/Jiandu/blob/main/README.zh-CN.md#记忆检索评测)。

连接 [Nova](./docs/guides/PLUGINS.md#automatic-installation-of-jiandu-and-nova) 后，班布会将桌面操作指引提供给模型。例如“先点开始，再点完成”，模型可以按按钮名称提前规划，每次操作后重新读取界面，核对结果再继续。在需要逐步确认的终端会话中，Nova Live 可以用本地 MiniLM 匹配简单请求，并接收班布流式返回的多步计划。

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

## 文档

[从源码构建](./docs/guides/GETTING_STARTED.md#build-from-source) · [配置](./docs/config-reference.md) · [部署](./docs/guides/DEPLOY.md)

## 参与贡献

欢迎一起做班布。你可以分享实际用法、反馈问题、讨论设计，也可以贡献代码、文档、示例或评测结果。

[GitHub Issues](https://github.com/bigduu/Bamboo-agent/issues) · [贡献指南](./CONTRIBUTING.md)

## 许可证

[MIT](./LICENSE) · [第三方声明](./THIRD_PARTY_NOTICES.md) · [Skill Creator (Apache-2.0)](./builtin_skills/skill-creator/LICENSE.txt)
