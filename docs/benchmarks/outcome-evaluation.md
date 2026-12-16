# Compare outcomes across Harbor jobs

Use this offline [MC-OE baseline](https://arxiv.org/abs/2612.17799) to ask whether
disagreement across executions predicts failure on a chosen primary run. It reads
local files with Python 3.9+ and makes no model calls.

## Prepare the cohort

Choose the primary job before looking at grades. Run the same single-step tasks
once per job in isolated environments using the [Harbor setup](../guides/GETTING_STARTED.md#evaluate-bamboo-with-harbor).
Use distinct job names and keep model, provider, prompt, build, tools and budgets
fixed. Supply at least two finished Harbor 0.28 job directories, primary first.
Use one adapter per comparison.

- **answer** compares the final native ATIF agent message after trimming outer
  whitespace and converting CRLF to LF. This suits short answers. Paraphrases
  can count as different answers. A blank or tool-only ending is `no_answer`.
- **state** compares a task-defined JSON snapshot. This suits coding tasks where
  two implementations can have identical observable behavior. Before grading,
  have the task harness capture the output of a fixed public probe at
  `/logs/artifacts/outcome.json` in the Linux sandbox. Harbor collects it at
  `<trial>/artifacts/logs/artifacts/outcome.json`. The standard Bamboo exporter
  alone does not produce this optional file.

For example, a task that transforms records can capture this probe result.

```json
{"state":{"exit_code":0,"rows":[{"id":1,"count":7}]}}
```

Use only the observed output. Exclude expected values, grader results, private
tests and incidental fields like timestamps. The producer defines equivalence
and must be trusted. The evaluator requires a single non-null `state` field,
sorts object keys and preserves array order, string content and numeric spelling
as serialized by Python. An available snapshot takes precedence even on timeout.
A finished run with no required snapshot is an input error. Other terminal
statuses without a snapshot form separate buckets by status.

## Generate the report

```bash
python3 -B scripts/outcome_eval.py --adapter answer jobs/main jobs/repeat-1 > answers.json
python3 -B scripts/outcome_eval.py --adapter state jobs/main jobs/repeat-1 jobs/repeat-2 jobs/repeat-3 > states.json
```

Keep job summaries, trial `result.json` files and each native pair of `run.json`
and `trajectory.json` under `agent/bamboo/<session>/<prompt>/` or directly under
`agent/`. The script checks job totals, trial and invocation uniqueness, task
rosters and checksums, initial prompts, Bamboo versions and recorded settings
excluding workspace. It rejects multiple prompts or attempts per trial or task.
Pin the actual binary and endpoint separately since the exports cannot identify
every build or server configuration.

## Interpret the JSON

- Each task reports bucket counts and runs in argument order. Answer and state
  contents are hashed. Root token counts exclude child runs and may be null.
- `entropy_nats` is the Shannon entropy of empirical bucket frequencies.
  Four identical outcomes yield 0. A two-two split yields ln(2). Agreement can
  still mean repeated failure. The score is not a probability of correctness.
- Only the primary trial supplies a label. Harbor must set `reward_valid` to
  true and `verifier_result.rewards.reward` to binary 0 or 1. Unlabeled tasks
  retain scores but do not enter pass rate, ranking or coverage denominators.
- `failure_average_precision` ranks higher entropy first with failure positive.
  It uses non-interpolated average precision, or null with no observed failures.
  `risk_coverage` retains lower entropy first and reports the failure fraction
  at each threshold. Both metrics include entire groups of tied scores.

This baseline gives each run one vote. Full PMI-OE needs additional decision
samples and likelihoods absent from these native artifacts. There is no inferred
OTHER mass or automatic change to Goal completion.

Run the regression suite with `python3 -B -m unittest scripts.tests.test_outcome_eval`.
