<h1>
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="./docs/assets/bamboo-logo-dark.svg">
    <img src="./docs/assets/bamboo-logo-light.svg" width="320" alt="Bamboo 班布">
  </picture>
</h1>

我们想把班布做成最先进的开源 Agent Harness，用 Rust 把运行开销做低。同一套引擎可以在终端跑，通过 HTTP 调用，也能用 SDK 嵌进自己的应用。模型和工具按需要配置，会话保存在本地。

一个任务拆到多个会话后，来回切换、追进度、收结果都费时间。把目标交给 [Supervisor](#supervisor)，它会分派任务、跟进进度、收集结果。你可以查看各会话的执行记录，按需审批和验收。

[快速开始](#开始使用) · [接入应用](#接入应用) · [评测](#评测) · [本地记忆](#本地记忆) · [架构](#架构) · [参与贡献](#参与贡献) · [English](./README.md)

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

进入一个在 `README.md` 中写明测试命令的项目，请班布读取这条命令。

```bash
cd "/path/to/sample-project"
bamboo -p "读取 $PWD/README.md，原样告诉我运行本项目测试的命令。请勿修改文件。"
```

```text
Read README.md
Run the tests using the following command: `python3 -m unittest discover -s tests`
```

班布 CLI 输出摘录，模型回复保留原文。

想在浏览器里对话，用带前端的版本运行 `bamboo serve`，再打开 [localhost:9562](http://127.0.0.1:9562)。[CLI 指南](./docs/guides/GETTING_STARTED.md#a-headless-one-shot-fastest-way-to-see-it-work) · [自定义模型配置](./docs/config-reference.md#choosing-a-provider-and-model)

## 接入应用

```mermaid
flowchart TD
    Client["终端 · HTTP · Rust SDK"] <-->|请求 / 回复和事件| Bamboo["班布 Agent 循环 · 本地会话"]
    Bamboo <-->|上下文、文本和工具请求| Router["选择提供方和模型"]
    Router <-->|请求和回复| Provider["大模型接口 · OpenAI 兼容（含本地） · Anthropic · Gemini"]
    Bamboo <-->|检查权限 / 返回工具结果| Tools["项目工具和 MCP"]
```

[HTTP 示例](./docs/guides/GETTING_STARTED.md#b-http-server--curl) · [API 参考](./docs/guides/API.md) · [Rust SDK 示例](./examples/sdk_quickstart.rs) · [Python、JavaScript、TypeScript、Go 和 Java SDK](./sdk/) · [模型配置](./docs/config-reference.md#choosing-a-provider-and-model)

## Supervisor

```mermaid
flowchart TD
    User["用户"] <-->|任务 / 结果| Supervisor["Supervisor"]
    Supervisor <-->|派发 / 执行证据| Work["Work · 目标和验收"]
    Work <-->|任务分配 / 提交结果| Session["执行会话 · 隔离工作树 · 独立权限"]
    Supervisor <-->|规划和复核| Child["子代理"]
```

[Supervisor 的职责](./docs/supervisor-identity.md#model-role-and-thinking-mode) · [Work 操作](./docs/guides/TICKET_CONTROLS.md) · [子代理配置](./docs/config-reference.md#sub-agents--external-cli-executors)

## 菩提桌面应用

菩提会自动准备和启动班布，让你在桌面窗口里处理任务。终端安装脚本支持 macOS 13.5 或更高版本的 Apple Silicon Mac，以及使用 APT 的 Linux x64 发行版。

```sh
curl -q --proto '=https' --proto-redir '=https' --tlsv1.2 -fsSL https://bigduu.github.io/Pavilion/install.sh | sh
```

开发中的 [Bamboo 原生桌面版](https://github.com/bigduu/Bodhi-AI/tree/dev/native-macos)也可以使用只包含 API 的引擎。macOS 桌面进程启动时指定同目录的原生浏览器宿主和独立的浏览器存储。浏览器文件选择和确认留在桌面端。缺少配置时，本机受管启动会拒绝继续。现有独立服务和 Bodhi 仍使用各自的启动方式。

[下载菩提](https://github.com/bigduu/Bodhi-AI/releases/latest)

## 评测

```mermaid
flowchart LR
    Task["Terminal-Bench 2.1 · 本地子集"] --> Pass["通过 60 / 78 题 · 76.92%"]
    Pass --> Detail["51 题正常退出 · 9 题超时后通过"]
    Task --> Fail["18 题未通过"]
    Grep["字面量 Grep P95 · 1,854 个 Rust 文件"] --> Before["优化前 · 2.07–2.35 秒"]
    Before --> After["优化后 · 135–140 毫秒"]
```

[Terminal-Bench 结果和方法](./docs/benchmarks/terminal-bench-2.1-2026-11-15/README.md) · [Grep 实测](https://github.com/bigduu/Bamboo-agent/pull/3014)

### 本地记忆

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
