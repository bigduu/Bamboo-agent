# Native Ultra Main finite Skills runtime

Issue #1943 brought local Native HTTP Ultra execution onto the registered
finite Skills host. Ordinary Root sessions now use that host's tool eligibility
and Skill selection in both Standard and Ultra.

## Execution boundary

`registered_main` checks the ordinary Root identity and requires a nonzero
host-selected revision for Ultra. Binding also requires the real
`SessionExecutionReservation`, registered Server Root executor, live runner
identity, cancellation token, permission policy and accepted input. The host
captures the revision and thinking mode. An inconsistent mode or a subsequent
durable selection invalidates that execution binding.

Native admission uses the canonical checkpoint and Inbox acknowledgment.
The same registered producer serves the Root coordinator callback and the typed
preappend factory. Available Skills use the scoped `skills_list` and
`skills_read` tools under the current Config, Project and workspace rules.
Finite execution uses its current input and verified source. Historical
Instruction metadata stays inert.

## Protocol and provider scope

An inbound API is distinct from the model provider used by a Native execution.
The current route registry provides:

| Inbound surface | Behavior | This child |
| --- | --- | --- |
| Native Bamboo chat/execute and Root coordinator | Canonical Session/Inbox plus real execution reservation | Local Ultra host binding |
| `/openai/v1/chat/completions`, `/openai/v1/responses` | Provider forwarding | No Main reservation is fabricated |
| `/anthropic/v1/messages`, `/anthropic/v1/complete` | Provider forwarding | Separate forwarding contract |
| `/gemini/v1beta/models/{model}:generateContent` and `:streamGenerateContent` | Provider forwarding | Separate forwarding contract |

`bamboo-llm::provider_factory::AVAILABLE_PROVIDERS` contains `openai`, `anthropic`,
`gemini`, `copilot`, and `bodhi`. OpenAI and Copilot have Chat-compatible and
Responses paths. Anthropic uses Messages; Gemini uses its native content format.
Bodhi explicitly routes to OpenAI, Anthropic or Gemini proxy formats. A configured
base URL or provider name alone does not establish protocol equivalence.

The host consumes domain Session/input/tool types through `SkillExecutionHost`
and the common Engine pipeline, before calls to `LLMProvider`. It adds no OpenAI
message semantics, endpoint handling or provider-specific permission decisions.
Protocol differences remain in `bamboo-llm` conversion and provider adapters.

## Regression matrix and limits

| Contract | Local regression |
| --- | --- |
| Native Ultra real reservation and current input | Actual chat/execute with a local fixture provider |
| Ordinary Standard and Ultra tool eligibility | Exact provider tool-set comparison, real Read and Jiandu recall, completed answer |
| Ultra selected Skill admission | Accepted typed selection with the current thinking mode and revision |
| Captured/durable Root mode and cancellation | Same-revision negative control, durable revision change, retained-host revocation |
| Legacy Instruction state | Historical pending selection does not inject Skill content or require `load_skill` |
| Ordinary Native Main | Existing finite Skills HTTP fixture family |
| OpenAI Chat, Responses, Anthropic, Gemini resource envelopes | Existing `skills_read_all_four_real_provider_envelopes_concatenate_raw_files_to_true_eof` converter regression |

These local tests use disposable data and fixture providers. Provider conversion
coverage is not a live account, network-service or model-behavior acceptance.
Copilot authentication and Bodhi proxy integration, configured-provider runtime
acceptance, the full three-platform matrix, child/deployed-worker binding,
compatible API activation and official legacy export retirement remain separate
work. Cross-machine/cluster implementation stays paused. This child does not
complete the migration trackers or change product release inputs.
