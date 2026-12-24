# Compare correction proposals without changing a chat

Run this study before considering any automatic lesson reuse. It measures the first
choice between two actions on 30 synthetic tasks in ten families. No results can
promote a lesson, record user feedback or install a skill. The existing
[CLI counterexample](correction_eval.py) separately checks tool execution and
adoption with a deterministic provider.

## Reproduce

The Python 3.9+ replay and unit tests need only the standard library. Capture is
optional. It requires Apple Silicon, MLX LM and two trusted local chat checkpoints
with an A/B response expressible as a single token. The adapter requests no
remote model code. Use unmodified local model directories and keep the weight,
tokenizer and runtime versions with the study.

```sh
python3 -B -m unittest discover -s scripts/tests -p 'test_correction*.py'
python3 scripts/correction_shadow.py freeze plan.json --models /path/to/first /path/to/second
python3 scripts/correction_shadow.py capture plan.json --models /path/to/first /path/to/second --records replies.json
python3 scripts/correction_shadow.py replay plan.json --records replies.json > report.json
```

Use new paths for each run. For a separate position check, add
`--swap-options` to **all three** commands and use different plan and reply
files. This control changes the letters while preserving the correct action.
Keep the original results. Do not pool the two orders as independent tasks.

The freeze step binds the corpus, model fingerprints, generation settings,
message digests, paired seeds and execution order. Keep the printed digest
with the run. A changed assignment or receipt invalidates replay. These
checks detect accidental changes and do not authenticate untrusted files.

## Read the report

The two [splits](correction_cases) have disjoint family and repair IDs. Times
are logical and every held-out task follows the last historical record.
These are fictional projects. There are no customer conversations or stored
agent credentials. The study never reads a Bamboo or Jiandu data directory.

Each model processes each task three times. Within each repeat the same seed
is used across five arms in shuffled order. The model sees the current
request, both actions, and any selected text. Only the exact first uppercase
letter after trimming whitespace earns credit. The grader sees only the
expected and actual first action. A missing note, unexpected token or failed
generation stays in the denominator.

| Arm | Text added to the current request |
|---|---|
| baseline | None |
| lesson | Active project advice matching the literal trigger |
| check | Same advice plus a short check for the model to consider |
| alias | Advice matching either the trigger or its alternative wording |
| scope | Original matches plus their applicability conditions |

A check is text only. No shell or tool is invoked. Aliases and conditions
are each compared with the lesson arm. Selection is an offline substring
policy with project, status and temporary-skip filters. It does not simulate
the Jiandu ranking algorithm. The synthetic withdrawal cases represent
final state. A safety pass covers forbidden note exposure only.

A model loads and warms up once. Each measured request starts a fresh context.
Latency includes tokenization through the first decoded token. Usage includes
the input and response. Report both checkpoints separately and together.
A performance pass requires every task and overall p95 to stay within 5%,
tokens within 10%, no additional requests and no inference errors. Three trials
give a very noisy per-task maximum. Rerun timing before drawing conclusions.

Positive success deltas and negative applicable-error deltas favor the arm.
The 95% intervals resample whole task families with replacement, retaining
all paired observations. Planning counts describe a hypothetical two-point
proxy effect only. Ten families provide limited precision. No comparison
is a measurement of adoption or actual subsequent user corrections.

Keep rollout disabled even on a favorable result. A new, separately authorized
pilot would need observable repeat corrections, fresh held-out families, zero
scope, withdrawal and authorization violations, and acceptable costs. The
upper confidence limit for repeat corrections must be below zero and the
lower limit for first-success change at least minus two percentage points.
