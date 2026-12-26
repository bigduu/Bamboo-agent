# Bamboo

[Quickstart](#try-it) · [Supervisor](#supervisor) · [HTTP and SDKs](#build-with-bamboo) · [Benchmarks](#benchmarks) · [简体中文](./README.zh-CN.md)

**Run a task in your terminal or coordinate several sessions with Supervisor.** Bamboo is a Rust agent runtime. Choose a model and permissions, then let the agent work with files, commands and MCP tools. Bamboo stores sessions locally and streams progress to your terminal or app.

[CLI startup](#cli-startup) · [When to delegate](#when-to-delegate) · [Run the benchmarks](./docs/testing/test-groups.md#reproduce-the-cli-benchmarks)

![Bamboo starts a session, reads README.md, and returns the test command.](docs/demos/cli-en.svg)

*Selected events from Bamboo CLI 2026.12.21, animated for clarity. A local test endpoint requested a real file read and returned a scripted answer.*

## Try it

### Install

Download the executable for your platform from the [latest GitHub release](https://github.com/bigduu/Bamboo-agent/releases/latest).

| Platform | Prebuilt executable |
|---|---|
| macOS | [Apple Silicon](https://github.com/bigduu/Bamboo-agent/releases/latest/download/bamboo-aarch64-apple-darwin) |
| Linux | [x64](https://github.com/bigduu/Bamboo-agent/releases/latest/download/bamboo-x86_64-unknown-linux-gnu) · [ARM64](https://github.com/bigduu/Bamboo-agent/releases/latest/download/bamboo-aarch64-unknown-linux-gnu) |
| Windows | [x64](https://github.com/bigduu/Bamboo-agent/releases/latest/download/bamboo-x86_64-pc-windows-msvc.exe) · [ARM64](https://github.com/bigduu/Bamboo-agent/releases/latest/download/bamboo-aarch64-pc-windows-msvc.exe) |

Rename the executable to `bamboo` (`bamboo.exe` on Windows) and put it on your `PATH`. On macOS and Linux, make it executable with `chmod +x bamboo`.

If you already use Rust, install the published crate with Cargo.

```bash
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

For the sample project above the answer was `python3 -m unittest discover -s tests`. Add `--stream-json` to follow the tool calls and final result in a script. Use `--json` for a single result.

To try the local transport before connecting a model, run `bamboo -p "ping" --echo`. This check makes no model call. [CLI guide](./docs/guides/GETTING_STARTED.md#a-headless-one-shot-fastest-way-to-see-it-work) · [Custom model setup](./docs/config-reference.md#choosing-a-provider-and-model)

## Supervisor

Give Supervisor a goal that spans several sessions. For example, ask one session to check a build and another to review the setup guide. Inspect each session's evidence before accepting the work.

![Illustrated example. Supervisor assigns two checks and brings back a build log and a missing documentation step for review.](docs/demos/supervisor-en.svg)

*Example workflow. Each execution session has its own permissions. A submission still needs review.*

When `bamboo serve` asks for tool approval, open the waiting session to answer. For new requests, Bamboo sends one reminder after 15 minutes if approval notifications are enabled. After 30 minutes it denies only that invocation and resumes the session. Restarting preserves the deadline. Requests already waiting when you upgrade keep their original behavior.

[Interactive tour](https://bigduu.github.io/Pavilion/tour/?lang=en) · Dispatch two subagents, add the missing cover and decide whether to allow `npm test`. The interactive example runs locally in your browser.

[Supervisor](./docs/supervisor-identity.md#model-role-and-thinking-mode) · [Work controls](./docs/guides/TICKET_CONTROLS.md) · [Sub-agent settings](./docs/config-reference.md#sub-agents--external-cli-executors)

## Build with Bamboo

| Use case | Entry point |
| --- | --- |
| Serve an agent over HTTP | Start `bamboo serve`. Follow the [curl example](./docs/guides/GETTING_STARTED.md#b-http-server--curl) or [API reference](./docs/guides/API.md). |
| Keep team members on the same work across batches | [Assign, continue and verify work](./docs/guides/API.md#use-agent-team-across-batches) from an ordinary session. |
| Run a separate headless browser | Pass `"instance":"isolated"` on each [browser tool call](./browser-runtime/README.md#isolated-browser) to keep tabs and site data separate from the workbench. |
| Stream changes to a client | Subscribe to [Ledger change notifications](./docs/guides/API.md#ledger-change-notifications) on the account event stream. |
| Embed the runtime in a Rust process | Start with the [Rust SDK example](./examples/sdk_quickstart.rs). |
| Write a client in another language | See the [Python, JavaScript, TypeScript, Go, and Java SDKs](./sdk/). |

A build with the frontend also serves browser chat at [localhost:9562](http://127.0.0.1:9562). Model providers and remote tools may receive the task context you send.

## Bodhi desktop app

Bodhi prepares and runs Bamboo for you from a desktop window. The terminal installer supports Apple Silicon Macs running macOS 13.5 or later and Linux x64 distributions that use APT.

```sh
curl -q --proto '=https' --proto-redir '=https' --tlsv1.2 -fsSL https://bigduu.github.io/Pavilion/install.sh | sh
```

The [native Bamboo desktop preview](https://github.com/bigduu/Bodhi-AI/tree/dev/native-macos) can bundle an API-only engine. Its macOS launcher selects a sibling native browser host at startup with separate browser storage. File selection and confirmation stay on the desktop. Incomplete managed configuration fails closed. Standalone servers and existing Bodhi builds retain their own launch paths.

[Bodhi downloads](https://github.com/bigduu/Bodhi-AI/releases/latest)

## Benchmarks

### CLI startup

**Keep your Bamboo data directory between runs.** In a [separate release test](./docs/testing/test-groups.md#release-cli-startup), reusing an initialized profile cut the median time to send a task from 34.28 s to 7.88 s. Preparing a profile just for one command took 42.01 s including setup.

On a fresh profile, the default CLI now checks for missing plugin versions while it initializes local state. We compared two local release builds with DeepSeek V4.1 Flash on a busy M1 Pro.

| Fresh profile · default settings | Median time to send the task | Median time to exit | Strict passes |
| --- | ---: | ---: | ---: |
| Before · `a406e4d16` | 19.82 s | 33.12 s | 10/12 |
| Parallel checks · `c00b55200` | 23.22 s | 39.23 s | 10/12 |

Both builds timed out on the same two inputs. The medians cover the ten completed pairs. The task clock stops when the local gateway receives the task, before the model answers. Comparing each input separately, parallel checks sent the task sooner in 6/10 pairs, with a median saving of 0.15 s. **We found no consistent speedup.**

If your first turn needs neither Jiandu nor Nova, you can let both install in the background. A short process can exit before installation finishes.

```sh
BAMBOO_PLUGIN_STARTUP=background bamboo -p "Read README.md and list the test commands."
```

[All 24 launches](./docs/benchmarks/deepseek-2026-12-26/comparison.csv) · [Timing, timeouts and reproduction](./docs/testing/test-groups.md#default-cli-startup-comparison)

### When to delegate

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

For explicit app commands, Bamboo can start the app while DeepSeek Flash plans the next steps. In the [12 timed runs](https://github.com/bigduu/Nova/blob/e308dc8c7f1598ef90a68bef8fae7024ebbadd84/docs/demos/desktop-task-macos.csv), median request preparation fell from 1.41 s to 0.70 s. The model still took about 1.7 s to return its first output. All six parallel launches started before that output arrived.

We tested Calculator, Dictionary and App Store with reasoning disabled on one Mac using a Bamboo development build. Median time to the first captured window frame fell from 4.45 s to 1.61 s across five pairs with recordings. Median time to the final reply fell from 10.54 s to 9.40 s across five pairs where both runs succeeded.

### Local memory

For optional Chinese and English semantic matching, [share a local MiniLM encoder](docs/guides/API.md#share-local-minilm-inference) between Nova and Jiandu. The service is disabled by default.

Can Bamboo find a project decision from a previous session? Bamboo uses [Jiandu](https://github.com/bigduu/Jiandu) to store and retrieve memories locally, then gives the model access to authorized evidence. We measured source retrieval and the model’s ability to abstain separately.

| Standalone Jiandu retrieval | v0.6.0 | v0.7.0 |
| --- | ---: | ---: |
| LongMemEval-S · All labeled sessions in top 3 | 51.7% (243/470) | **73.4% (345/470)** |
| LoCoMo · All labeled turns in top 3 | 39.5% (606/1,533) | 39.5% (606/1,533) |

These scores measure Jiandu’s ability to find sources. Bamboo automatically installs the signed Jiandu and Nova [plugins](./docs/guides/PLUGINS.md) from npm on supported systems. See [Jiandu’s benchmark](https://github.com/bigduu/Jiandu#memory-benchmarks) for exclusions and reproduction steps.

When [Nova](./docs/guides/PLUGINS.md#automatic-installation-of-jiandu-and-nova) is connected, Bamboo gives the model its desktop guidance. For “click Start, then Finish”, the model can plan by label and verify each screen before acting again. In supervised terminal sessions, Nova Live can use local MiniLM for simple requests and stream multi-step plans from Bamboo.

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
