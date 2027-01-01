# Bamboo

**A high-performance AI agent harness in Rust.** Use Personal Bot for everyday tasks and coordinate project work across sessions.

[Quickstart](#try-it) · [Supervisor demo](#supervisor) · [Features](#features) · [Benchmarks](#benchmarks) · [Contribute](#contribute) · [简体中文](./README.zh-CN.md)

- **Delegate and review.** Split checks within a session using Agent Team. Review results across sessions with Supervisor.
- **Pick up where you left off.** Resume a chat, retrieve earlier turns or save project decisions with Jiandu.
- **Control access.** Choose models and permissions. Add MCP tools, browse the web or connect Nova for desktop tasks.

## Performance at a glance

| Local benchmark | Result |
| --- | --- |
| [CLI cold start](#cli-startup) | **13.44 → 3.51 s** to first task request, down **73.9%** |
| [Full CLI run](#cli-startup) | **19.80 → 9.79 s** to exit, down **50.6%** |
| [Terminal-Bench 2.1](./docs/benchmarks/terminal-bench-2.1-2026-11-15/README.md) | **60/78** on a local subset, including 9 passes after timeout |

CLI medians cover 12 paired runs with DeepSeek V4.1 Flash and fresh profiles. Both local release-mode builds from `dev` passed 12/12. Startup ends at the local gateway, before the first token.

## Supervisor

**Personal Bot** is the default Supervisor conversation. Reopen it to pick up your history, write a draft or check your [personal agenda](./docs/supervisor-identity.md#personal-bot). Try a request like this one.

> I’m waiting for Lin’s quote. Remind me tomorrow at 10 am Shanghai time to follow up. Draft a short message here.

Personal Bot can save the task in your personal Ledger and schedule a reminder. You can ask to move the reminder, mark the task done or cancel it. Recording who owes you a reply does not start inbox monitoring or send the draft.

For ongoing checks, open **Briefs & follow-ups**. You can set morning and evening briefings or ask “Watch the Windows acceptance ticket until it’s ready for review.” Check the proposed goal and source, then choose **Allow and start**. [Follow-ups](./docs/supervisor-identity.md#briefs-and-follow-ups) stop when Bamboo exits. Choose **Resume checks** after relaunch. Missed briefings are skipped.

Open **Project goal** from a Project Manager conversation or its board. Set a goal and acceptance criteria. By default the Manager observes progress. You can authorize it to start eligible Ready Tickets within scope. Read updates and blockers in Personal Bot's **Project reports**. After Bamboo exits, resume each [Project Manager](./docs/supervisor-identity.md#project-manager-goals) explicitly. On a standalone server you can [allow read-only checks to resume](./docs/guides/API.md#project-manager-goals) for a specific goal until a deadline.

When starting a [coding Ticket through the API](./crates/infra/bamboo-skills/assets/bamboo-manual/references/work.md#project-work), you can name an existing GitHub PR. The Project Manager checks CI and review at handoff and can ask the original Worker to fix one failure. You decide whether to accept the result or merge the PR.

For a saved read-only Goal with `goal.ready_from.verify_results=true`, you can authorize an input correction in advance. For example, set `rework` inside `ready_from` to `[{"id":"F","message":"Use the revised count of 12."}]`. After the first round of results, Bamboo sends the correction once to the original Worker and refreshes affected dependents. Choose only input tasks without prerequisites. Omit the field when no correction is authorized.

To allow a single formatting retry for task H, add `"repair_format":["H"]` to the verified `ready_from` request. If the Worker returns prose or an equation, the Host asks that same Worker for the integer alone before dispatching dependents. Only select `sum_i64` or canonical integer `exact=` tasks. Exclude amendments and any task where retries are prohibited. A well-formed wrong value never triggers this retry.

For project work, you can ask the same conversation to coordinate separate sessions.

> Check [project] at [commit]. Ask me if the target is unclear. Have one session build it and another follow the installation guide. Bring me the log and any missing steps. I’ll decide whether to release.

![Example workflow. Supervisor assigns two checks and brings back a build log and a missing setup step for review.](docs/demos/supervisor-en.svg)

The default Supervisor coordinates your projects and sessions in this Bamboo instance. Each execution session uses its own tools and permissions. Review pending approvals, ask for missing evidence and decide whether to accept the work.

**[Try the interactive tour](https://bigduu.github.io/Pavilion/tour/?lang=en)** · In this browser simulation, assign two subagents, add a missing cover and decide whether to allow `npm test`.

[Open the default Supervisor](./docs/guides/API.md#open-the-default-supervisor) · [Read session history](./docs/guides/supervisor-current-user-history.md) · [Two-project recovery test](./docs/testing/test-groups.md#two-project-recovery)

<details>
<summary>Try this with your local Supervisor</summary>

Choose a project registered in your Bamboo instance. Replace `[project]` and `[commit]` above. Include the registered workspace path if the project name is ambiguous. Save the prompt as `task.txt` in the Bamboo source checkout. The script's working directory does not select the target project.

From a Bamboo source checkout, use Node.js 22+ to check a running Bamboo or Bodhi backend at `127.0.0.1:9562`. The backend must already allow local owner access from this client and have a model configured. The script cannot sign in or use your browser cookies.

```sh
node scripts/bamboo-task.cjs inspect
```

Continue only if the output shows `mutations_supported` is `true`. This checks compatibility only. If the flag is false, use a [compatible backend](./docs/guides/SUPERVISOR_TASK_CLI.md#compatibility-and-access). The next command submits a real task and may incur model costs.

```sh
node scripts/bamboo-task.cjs submit --supervisor --prompt-file task.txt --watch --include-output
```

The receipt confirms submission. Check the session for results. If [observation times out](./docs/guides/SUPERVISOR_TASK_CLI.md#status-visible-output-and-events), check progress before resubmitting.

</details>

## Try it

### Install

Download the executable for your platform from the [latest GitHub release](https://github.com/bigduu/Bamboo-agent/releases/latest).

| Platform | Prebuilt executable |
|---|---|
| macOS | [Apple Silicon](https://github.com/bigduu/Bamboo-agent/releases/latest/download/bamboo-aarch64-apple-darwin) |
| Linux | [x64](https://github.com/bigduu/Bamboo-agent/releases/latest/download/bamboo-x86_64-unknown-linux-gnu) · [ARM64](https://github.com/bigduu/Bamboo-agent/releases/latest/download/bamboo-aarch64-unknown-linux-gnu) |
| Windows | [x64](https://github.com/bigduu/Bamboo-agent/releases/latest/download/bamboo-x86_64-pc-windows-msvc.exe) · [ARM64](https://github.com/bigduu/Bamboo-agent/releases/latest/download/bamboo-aarch64-pc-windows-msvc.exe) |

Rename the executable to `bamboo` (`bamboo.exe` on Windows) and put it on your `PATH`. On macOS and Linux, make it executable with `chmod +x bamboo`.

You can also install with [npm](./npm/README.md) on Node.js 22.14+ or with Cargo if you use Rust. Choose one command.

```sh
npm install --global @bigduu/bamboo-agent
# or
cargo install bamboo-agent --locked
```

### Run your first task

On first use, choose a provider and enter its API key in the setup wizard. New accounts on the built-in OpenAI endpoint default to `gpt-6.3-astra`. To select another model available to your account, run `bamboo init --model YOUR_MODEL_ID`.

```bash
bamboo init
```

In a project whose README documents its tests, run the following command.

```sh
bamboo -p "Read README.md. Return just the test command."
```

![Bamboo starts a session, reads README.md, and returns the test command.](docs/demos/cli-en.svg)

*Selected events from Bamboo CLI 2026.12.21, animated for clarity. A local test endpoint requested a real file read and returned a scripted answer.*

For the sample project above the answer was `python3 -m unittest discover -s tests`. Add `--stream-json` to follow the tool calls and final result in a script. Use `--json` for a single result.

To try the local transport before connecting a model, run `bamboo -p "ping" --echo`. This check makes no model call. [CLI guide](./docs/guides/GETTING_STARTED.md#a-headless-one-shot-fastest-way-to-see-it-work) · [Custom model setup](./docs/config-reference.md#choosing-a-provider-and-model)

### Give a teammate optional background

Ask Bamboo to give a new local Worker or built-in Explorer a short task and attach a reference table as a shared brief. Keep required instructions in the task. For example, ask “Check the totals. Attach the discount table as optional background and consult it only for discounted items.”

In an ordinary Root conversation, a new `SubAgent` chat can include `"shared_brief":{"title":"Discounts","text":"A 10%, B 20%"}`. The member sees the title and byte count. It can call `read_assignment_brief({})` for that text alone. The title and text limits are 80 and 4,096 UTF-8 bytes. Sharing a brief grants no history access or extra permissions.

The original tool call stays in the owner's conversation. The member may read the brief more than once during the initial assignment. Each successful read adds the text to the member's normal tool history. A new user or inbox message, a changed assignment, or loss of the original call prevents further reads. Earlier results remain subject to normal history retention.

After a permission pause, Bamboo checks the original message, caller, argument bytes and current approval before restoring that one assignment. If the checkpoint is missing, send a fresh task with the required instructions in the message. Tool start and approval parameter previews hide the brief. The original history, successful reads and explicitly enabled [raw Responses debug files](./docs/config-reference.md) can contain the text. Share only material the member may see.

### Work interactively

Run `bamboo tui` in a terminal. If the default local server is unavailable, Bamboo offers to start it. Press `Ctrl+P` to find a session, `Ctrl+O` to choose a model and reasoning effort, or `F1` for [keybindings](./docs/tui-keybindings.md).

## Features

### Choose how to split the work

| What you need | How to do it |
| --- | --- |
| A second opinion during one conversation | Ask an [Agent Team](./docs/guides/API.md#use-agent-team-across-batches) to split independent checks. Send one complete message to start a member. Use the returned `actor_id` as `target` to continue with that member. |
| Progress across separate sessions | Give [Supervisor](#supervisor) the goal. It can follow up on your work while each session keeps its own history. |
| Delivery with dependencies | Organize [project work](./docs/guides/PROJECT_WORK_BOARD.md) into tickets. Set dependencies, inspect artifacts and [review submissions](./docs/guides/TICKET_CONTROLS.md). Dispatch depends on the Host's policy and capacity. |

To run workers elsewhere, configure [remote workers](./docs/README.md#remote-sub-agents) or choose an [external executor](./docs/config-reference.md#sub-agents--external-cli-executors) such as Claude Code or Codex.

In a shared pool, set [permission limits per worker](./docs/config-reference.md#permission-limits-for-remote-workers). Bamboo balances work across eligible machines using their available slots.
Bind a scheduled role to a [named cluster](./docs/config-reference.md#restrict-a-pool-to-a-cluster) to change which authorized Workers can receive new tasks while the Host is running.

### Keep a task moving

- **Divide longer investigations.** With Agent Team guidance enabled, give each independent check a goal and the evidence you need. Bamboo can suggest splitting a long investigation while keeping a single batch of reads local. The coordinator checks the results and handles gaps. [See an example](./docs/guides/API.md#continue-in-the-same-session).
- **Resume and steer.** Continue a saved session with `bamboo -s SESSION_ID -p "Check the failing test again."`. During a run, [queue a correction](./docs/session-guidance.md) for the next model call or the next run. In long conversations the default context strategy lets the agent retrieve earlier turns from [local history](./docs/architecture.md#sessions-and-recovery). [Adaptive retention](./docs/guides/GETTING_STARTED.md#try-adaptive-retrieval-windows) keeps extra evidence while it fits below the compression trigger.
- **Trace model retries.** Set `RUST_LOG=bamboo_llm::request=info` and group log entries by `logical_request_id`. HTTP retries increment `attempt` within a `provider_call_id`. Recovery calls keep the logical ID and report their stage and reason. `reasoning_effort` describes the request, while `service_tier` comes from the provider's reply. Missing or unknown values do not prove a downgrade.
- **Track commitments.** Confirm a suggested [Ledger todo](./docs/guides/API.md#ledger-todos), change its due date, snooze a reminder or mark it done. Use [schedules](./docs/config-reference.md#schedules-schedulesjson) for recurring tasks and [workflows](./docs/guides/WORKFLOW-DEFINITION-AUTHORING.md) for repeatable steps.
- **Remember decisions.** Ask [Jiandu](#local-memory) to save or retrieve a project decision across sessions. Project memory requires a project binding. Automatic recall is optional.

### Tools and permissions

- **Member delegation.** A [named coordinator](./docs/config-reference.md#bounded-delegation-for-a-named-member) can assign inspections to a built-in explorer or reviewer and wait for its result. Existing named members keep their current permissions.
- **Workspace.** Read and edit files, search code, inspect images and run commands. [Permission modes](./docs/config-reference.md#permissions) govern what runs unattended. Model providers and remote tools may receive task context.
- **Web and desktop.** Use the browser tool for web pages. With a supported browser backend, pass `"instance":"isolated"` on each call for a [separate headless browser](./browser-runtime/README.md#isolated-browser). For native windows, explicitly connect the [Nova desktop service](#desktop-startup-with-nova). On macOS, prepare Nova.app and grant the required OS permissions separately.
- **Extensions.** Connect [MCP servers](./docs/config-reference.md#mcp-servers), package team instructions as [Skills](./docs/skills-and-project-instructions.md) and automate steps with [hooks](./docs/lifecycle-hooks.md).

On `dev`, Bamboo checks for official plugin updates after startup by default. The first explicit memory operation or Nova connection can install the corresponding missing signed plugin on supported hosts. Removing a plugin opts it out of automatic reinstallation. [Choose on-demand, eager, background or offline operation](./docs/guides/PLUGINS.md#choose-a-startup-policy).

<details>
<summary>Handling approvals while the server is running</summary>

When `bamboo serve` asks for tool approval, open the waiting session to answer. For new requests, Bamboo sends one reminder after 15 minutes if approval notifications are enabled. After 30 minutes it denies only that invocation and resumes the session. Restarting preserves the deadline. Requests already waiting when you upgrade keep their original behavior.

</details>

## Build with Bamboo

| Use case | Entry point |
| --- | --- |
| Start a chat over HTTP and stream events | Run `bamboo serve`. See the [curl example](./docs/guides/GETTING_STARTED.md#b-http-server--curl) and [API and SSE reference](./docs/guides/API.md). Builds with a frontend also serve browser chat at [localhost:9562](http://127.0.0.1:9562). |
| Connect an ACP editor or evaluation harness | Run `bamboo acp` for [ACP v1 over stdio](./docs/guides/GETTING_STARTED.md#evaluate-bamboo-with-harbor). |
| Keep scheduled ACP jobs out of personal history | Start [`bamboo acp --isolated`](./docs/guides/GETTING_STARTED.md#isolate-an-acp-job) with your provider settings. Storage is temporary by default. Add [`--session-dir`](./docs/guides/GETTING_STARTED.md#resume-a-private-acp-session-after-restart) to resume a private session after restart. |
| Embed the runtime in a Rust process | Start with the [Rust SDK example](./examples/sdk_quickstart.rs). |
| Connect to a running server | Use the [Python, JavaScript, TypeScript, Go or Java clients](./sdk/). Subscribe to [Ledger changes](./docs/guides/API.md#ledger-change-notifications) on the account event stream. |
| Receive messages and trace requests | Connect Telegram or Feishu with [Magpie](./docs/guides/CONNECT.md). Trace requests with [OpenTelemetry](./docs/guides/OPENTELEMETRY.md). |

## Bodhi desktop app

Bodhi prepares and runs Bamboo for you from a desktop window. The terminal installer supports Apple Silicon Macs running macOS 13.5 or later and Linux x64 distributions that use APT.

```sh
curl -q --proto '=https' --proto-redir '=https' --tlsv1.2 -fsSL https://bigduu.github.io/Pavilion/install.sh | sh
```

The [native Bamboo desktop preview](https://github.com/bigduu/Bodhi-AI/tree/dev/native-macos) can bundle an API-only engine. Its macOS launcher selects a sibling native browser host at startup with separate browser storage. File selection and confirmation stay on the desktop. Incomplete managed configuration fails closed. Standalone servers and existing Bodhi builds retain their own launch paths.

[Bodhi downloads](https://github.com/bigduu/Bodhi-AI/releases/latest)

## Benchmarks

### CLI startup

On a busy M1 Pro we compared two local release-mode builds using DeepSeek V4.1 Flash. We alternated which build ran first across 12 matched pairs of synthetic ledger tasks, each with a fresh profile. The tasks only needed files. The on-demand build checked plugin versions in the background after startup and ran without installing Jiandu or Nova.

| Fresh profile · release builds | Median time to send the task | Median time to exit | Strict passes |
| --- | ---: | ---: | ---: |
| Before · `40433745e` | 13.44 s | 19.80 s | 12/12 |
| On demand · `875653f07` | **3.51 s** | **9.79 s** | 12/12 |

The on-demand build sent the first task earlier in all 12 pairs, with a median paired saving of **9.46 s**. Timing stops at the local gateway. The two builds made 36 and 24 model calls respectively, all matched to OpenCode Go receipts. The change in total CLI time includes the difference in model activity.

**First use still includes installation.** In separate tests with empty caches, the first memory write took 33.86 s and the first Nova connection took 39.20 s with Nova.app already available. For preinstallation or offline use, see [plugin settings](./docs/guides/PLUGINS.md#choose-a-startup-policy).

[All 24 launches](./docs/benchmarks/deepseek-2026-12-27/comparison.csv) · [Method and reproduction](./docs/testing/test-groups.md#default-cli-startup-comparison) · [First-use checks](./docs/testing/test-groups.md#first-use-of-each-plugin)

### When to delegate

When another session already holds a fact, [ask it directly](./docs/guides/SESSION_MESSAGING.md#send-and-reply).
For a question or answer consisting only of ASCII identifiers, a `scope=current_user`
`send` or `reply` can set `message_fields` to the requested count (1–16).
For example, `"message":"build-42 linux_x64","message_fields":2` checks for
two identifiers made of letters, digits, underscores or hyphens, separated by one space.
Omit the check for prose or other formats. A mismatch rejects that attempt before
delivery. Each sender chooses independently. The check verifies shape only.

On ten small ledger and table-join inputs, a two-worker team got one more answer right and took longer. Start with one session for work this small.

| DeepSeek V4.1 Flash · local run | Correct | Median CLI time | Total requests |
| --- | ---: | ---: | ---: |
| One session | 9/10 | 25.81 s | 42 |
| Two workers | 10/10 | 34.44 s | 108 |

Bamboo 2026.12.33 ran each input once per mode. Across the nine pairs with complete usage, the team used **3.71×** as many tokens, including cached input. In a separate two-project test, Bamboo blocked early dispatch, rejected a bad submission and recovered after a restart to accept all three items. A script called the owner APIs. The model chose tasks and calculated answers.

In a local pilot, [two Terminal-Bench 4.1 tasks and four FrontierHarness v1.1 tasks](./docs/benchmarks/deepseek-2026-12-24/public.csv) passed independent checks. Each selected task ran once, with a shorter time limit for WAL. Results apply only to the listed tasks.

[Per-run data, public tasks and limitations](./docs/testing/test-groups.md#interpret-the-deepseek-results) · [Two-project recovery](./docs/testing/test-groups.md#two-project-recovery) · [Reproduction guide](./docs/testing/test-groups.md#reproduce-the-cli-benchmarks)

### Historical and component results

| Workload | Observed result |
| --- | --- |
| [Nova desktop tasks on macOS](https://github.com/bigduu/Nova/blob/e308dc8c7f1598ef90a68bef8fae7024ebbadd84/README.md#macos-desktop-benchmark) | In six local pairs, median time from Send to app process creation fell from 3.97 s to **0.97 s**. Three parallel launches took under one second. Verified replies rose from 5/6 to 6/6. |
| [Terminal-Bench 2.1 local subset](./docs/benchmarks/terminal-bench-2.1-2026-11-15/README.md) | 60 of 78 tasks passed (76.92%) with DS Flash high and Auto permissions. 51 exited normally and 9 passed verification after timeout. |
| [Literal Grep over 1,854 Rust files](https://github.com/bigduu/Bamboo-agent/pull/3014) | P95 latency dropped from 2.07–2.35 s to 135–140 ms. |
| [History page, 100 of 20,000 synthetic messages](https://github.com/bigduu/Bamboo-agent/pull/3663) | Across 50 in-process requests, warm P95 fell from 14.832 to **0.143 ms**. Cold read with replay took 60.402 ms. Excludes model latency. |

[Evaluate Bamboo with Harbor](./docs/guides/GETTING_STARTED.md#evaluate-bamboo-with-harbor)

### Desktop startup with Nova

When [Nova](./docs/guides/PLUGINS.md#jiandu-and-nova-on-demand) is connected, Bamboo gives the model its desktop guidance. For “click Start, then Finish”, the model can plan by label and verify each screen before acting again. In supervised terminal sessions, Nova Live can use local MiniLM for simple requests and stream multi-step plans from Bamboo.

For explicit app commands, Bamboo can start the app while DeepSeek Flash plans the next steps. In the [12 timed runs](https://github.com/bigduu/Nova/blob/e308dc8c7f1598ef90a68bef8fae7024ebbadd84/docs/demos/desktop-task-macos.csv), median request preparation fell from 1.41 s to 0.70 s. The model still took about 1.7 s to return its first output. All six parallel launches started before that output arrived.

We tested Calculator, Dictionary and App Store with reasoning disabled on one Mac using a Bamboo development build. Median time to the first captured window frame fell from 4.45 s to 1.61 s across five pairs with recordings. Median time to the final reply fell from 10.54 s to 9.40 s across five pairs where both runs succeeded.

### Local memory

For optional Chinese and English semantic matching, [share a local MiniLM encoder](docs/guides/API.md#share-local-minilm-inference) between Nova and Jiandu. The service is disabled by default.

Can Bamboo find a project decision from a previous session? Bamboo uses [Jiandu](https://github.com/bigduu/Jiandu) to store and retrieve memories locally, then gives the model access to authorized evidence. We measured source retrieval and the model’s ability to abstain separately.

| Standalone Jiandu retrieval | v0.6.0 | v0.7.0 |
| --- | ---: | ---: |
| LongMemEval-S · All labeled sessions in top 3 | 51.7% (243/470) | **73.4% (345/470)** |
| LoCoMo · All labeled turns in top 3 | 39.5% (606/1,533) | 39.5% (606/1,533) |

These scores measure Jiandu’s ability to find sources. See [Jiandu’s benchmark](https://github.com/bigduu/Jiandu#memory-benchmarks) for exclusions and reproduction steps.

The native `memory` tool accepts optional `aliases` on a single `query` call. For example, a host searching for `极光` can include `"aliases": ["aurora"]`. Bamboo searches both terms without saving the alias or translating future queries. To refresh a pre-0.7 index, run `rebuild` in the authorized scope.

<details>
<summary>Bamboo experiment · Can the model abstain when memory lacks the answer?</summary>

With the retrieved evidence held fixed, we prompted Qwen2.5 1.5B to check the requested field and flag conflicting records. Correct abstentions rose from **100/128 to 124/128**, while correct answers on answerable questions slipped from 131/168 to 130/168. Overall exact matches rose from 231/296 (78.0%) to 254/296 (85.8%).

This local prompt experiment used 248 synthetic questions during development. On a further 48 questions tested after freezing the prompt, exact matches rose from 34 to 41. The experiment skipped retrieval and tool execution, so it cannot establish end-to-end accuracy for a released client.

</details>

## Architecture

```mermaid
flowchart LR
    Bodhi["Bodhi desktop"] -->|Opens| Lotus["Lotus Next UI"]
    Bodhi -->|Manages| Bamboo["Bamboo runtime"]
    Lotus <-->|HTTP and WebSocket| Bamboo
    Bamboo <-->|Memory plugin| Jiandu["Jiandu"]
    Bamboo -.->|MCP plugin| Nova["Nova desktop tools"]
    Magpie["Magpie messaging"] -.->|Optional connector| Bamboo
```

[Architecture guide](./docs/architecture.md)

### Tool discovery

If a deferred tool changes, the model must discover it again before using it.
Bamboo checks the full definition, including constraints that OpenAI Responses
may omit. Old searches can still appear in conversation history. A scoped
Skill or Workflow result cannot unlock a broader tool.

Bamboo saves OpenAI client discovery evidence locally in the same transcript
item. Only the provider payload goes to the model. Older versions may reject
new records when checking their IDs. Back up sessions before downgrading.

## Docs

[Build from source](./docs/guides/GETTING_STARTED.md#build-from-source) · [Configuration](./docs/config-reference.md) · [Deployment](./docs/guides/DEPLOY.md)

## Contribute

We’d like to hear how you use Bamboo and where you get stuck. Report a bug, propose a design change, or contribute code, docs, examples, or benchmark results.

[GitHub Issues](https://github.com/bigduu/Bamboo-agent/issues) · [Contribution guide](./CONTRIBUTING.md)

## License

[MIT](./LICENSE) · [Third-party notices](./THIRD_PARTY_NOTICES.md) · [Skill Creator (Apache-2.0)](./builtin_skills/skill-creator/LICENSE.txt)
