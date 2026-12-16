"""Offline empirical outcome entropy for matched Bamboo / Harbor jobs."""

from __future__ import annotations

import argparse
import hashlib
import json
import math
from collections import Counter
from dataclasses import dataclass
from itertools import groupby
from pathlib import Path


def require(condition, message):
    if not condition:
        raise ValueError(message)


def unique_object(pairs):
    result = dict(pairs)
    require(len(result) == len(pairs), "duplicate JSON key")
    return result


def read_object(path):
    try:
        require(
            path.resolve() == path and path.is_file(), "expected a regular file without symlinks"
        )
        value = json.loads(path.read_text(encoding="utf-8"), object_pairs_hook=unique_object)
        require(isinstance(value, dict), "expected a JSON object")
        return value
    except ValueError as exc:
        raise ValueError(f"{path}: {exc}") from exc


def digest(value):
    encoded = json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)
    return hashlib.sha256(encoded.encode()).hexdigest()


def field(record, key):
    value = record.get(key)
    require(isinstance(value, str) and value.strip(), f"missing or invalid {key}")
    return value


@dataclass(frozen=True)
class Prediction:
    invocation_id: str
    policy: str
    prompt: str
    status: str
    bucket: str
    tokens: int | None


def answer_bucket(steps):
    """Only the terminal answer counts. Never reuse a pre-tool message."""
    last = steps[-1]
    if last.get("source") != "agent" or last.get("tool_calls"):
        return "no_answer"
    text = last.get("message")
    require(isinstance(text, str), "expected native ATIF text")
    text = text.replace("\r\n", "\n").strip()
    return "text:" + digest(text) if text else "no_answer"


def state_bucket(path):
    # A task-owned snapshot of observable output, captured before grading.
    snapshot = read_object(path)
    require(
        set(snapshot) == {"state"} and snapshot["state"] is not None,
        "expected a non-null state as the only snapshot field",
    )
    return "state:" + digest(snapshot["state"])


def predict(trial, adapter):
    agent = trial / "agent"
    runs = list(agent.glob("bamboo/*/*/run.json"))
    if (agent / "run.json").exists():
        runs.append(agent / "run.json")
    require(len(runs) == 1, "expected exactly one native Bamboo run")
    run = read_object(runs[0])
    trajectory = read_object(runs[0].with_name("trajectory.json"))
    require(
        run.get("schema_version") == 1 and trajectory.get("schema_version") == "ATIF-v1.8",
        "unsupported Bamboo or ATIF schema",
    )
    invocation = field(run, "invocation_id")
    require(invocation == trajectory.get("trajectory_id"), "trajectory ID mismatch")
    status = field(run, "status")
    require(
        status in {"finished", "timed_out", "error", "cancelled", "paused"},
        "unfinished or unknown run status",
    )
    extra = trajectory.get("extra")
    require(isinstance(extra, dict) and extra.get("status") == status, "stale trajectory")
    settings = run.get("settings")
    require(isinstance(settings, dict), "missing settings")
    field(settings, "model")
    field(settings, "provider")
    policy = digest(
        [field(run, "bamboo_version"), {k: v for k, v in settings.items() if k != "workspace"}]
    )
    steps = trajectory.get("steps")
    require(
        isinstance(steps, list) and steps and all(isinstance(s, dict) for s in steps),
        "missing or invalid trajectory steps",
    )
    require(steps[0].get("source") == "user", "missing native prompt")
    prompt = digest(field(steps[0], "message"))
    snapshot = trial / "artifacts/logs/artifacts/outcome.json"
    if adapter == "state" and (status == "finished" or snapshot.exists() or snapshot.is_symlink()):
        bucket = state_bucket(snapshot)
    elif status != "finished":
        bucket = "status:" + status
    else:
        bucket = answer_bucket(steps)
    usage = run.get("usage")
    tokens = usage.get("total_tokens") if isinstance(usage, dict) else None
    require(usage is None or (type(tokens) is int and tokens >= 0), "invalid usage")
    return Prediction(invocation, policy, prompt, status, bucket, tokens)


def distribution(predictions):
    counts = Counter(p.bucket for p in predictions)
    n = len(predictions)
    frequencies = [count / n for count in sorted(counts.values())]
    return {
        "buckets": dict(sorted(counts.items())),
        "main_bucket": predictions[0].bucket,
        "entropy_nats": math.fsum(-p * math.log(p) for p in frequencies),
        "runs": [
            {
                "invocation_id": p.invocation_id,
                "status": p.status,
                "bucket": p.bucket,
                "root_tokens": p.tokens,
            }
            for p in predictions
        ],
    }


def main_reward(result):
    """Harbor 0.28 trial reward. Invalid measurements are never inferred failures."""
    if result.get("reward_valid") is not True:
        return None
    verifier = result.get("verifier_result")
    rewards = verifier.get("rewards") if isinstance(verifier, dict) else None
    reward = rewards.get("reward") if isinstance(rewards, dict) else None
    if type(reward) in (int, float) and reward in (0, 1):
        return int(reward)
    return None


def metrics(rows):
    labeled = [row for row in rows if row["main_reward"] is not None]
    failures = sum(row["main_reward"] == 0 for row in labeled)
    ordered = sorted(labeled, key=lambda row: row["entropy_nats"])
    groups = []
    curve = []
    retained = errors = 0
    for score, group in groupby(ordered, key=lambda row: row["entropy_nats"]):
        cohort = list(group)
        failed = sum(row["main_reward"] == 0 for row in cohort)
        groups.append((len(cohort), failed))
        retained += len(cohort)
        errors += failed
        curve.append(
            {
                "max_entropy_nats": score,
                "coverage": retained / len(labeled),
                "risk": errors / retained,
            }
        )

    # Non-interpolated average precision, taking each tied threshold together.
    seen = detected = 0
    ap = 0.0
    for size, failed in reversed(groups):
        seen += size
        detected += failed
        ap += failed * detected / seen
    return {
        "labeled": len(labeled),
        "unlabeled": len(rows) - len(labeled),
        "failures": failures,
        "pass_rate": (len(labeled) - failures) / len(labeled) if labeled else None,
        "failure_average_precision": ap / failures if failures else None,
        "risk_coverage": curve,
    }


def load_job(job, adapter, invocations, trials, *, primary):
    job = job.resolve()
    summary = read_object(job / "result.json")
    stats = summary.get("stats")
    require(
        summary.get("finished_at")
        and isinstance(stats, dict)
        and stats.get("n_running_trials") == stats.get("n_pending_trials") == 0,
        f"{job}: expected a finished Harbor job",
    )
    tasks = {}
    for trial in sorted(job.iterdir()):
        if not trial.is_dir() or trial.name.startswith("."):
            continue
        try:
            result = read_object(trial / "result.json")
            require(
                result.get("schema_version", 1) == 1 and not result.get("step_results"),
                "expected a single-step Harbor v1 trial",
            )
            name = field(result, "task_name")
            require(name not in tasks, f"multiple trials for {name} in one job")
            prediction = predict(trial, adapter)
            require(prediction.invocation_id not in invocations, "duplicate Bamboo invocation")
            invocations.add(prediction.invocation_id)
            trial_id = field(result, "id")
            require(trial_id not in trials, "duplicate Harbor trial")
            trials.add(trial_id)
            reward = main_reward(result) if primary else None
            tasks[name] = field(result, "task_checksum"), prediction, reward
        except ValueError as exc:
            raise ValueError(f"{trial}: {exc}") from exc
    require(tasks, f"{job}: no trials")
    require(len(tasks) == summary.get("n_total_trials"), f"{job}: incomplete trial roster")
    return tasks


def evaluate(jobs, adapter):
    require(len(jobs) >= 2, "provide a primary job and at least one repeat")
    require(adapter in {"answer", "state"}, "unknown adapter")
    invocations, trials = set(), set()
    main, *repeats = [
        load_job(job, adapter, invocations, trials, primary=i == 0) for i, job in enumerate(jobs)
    ]
    for path, repeat in zip(jobs[1:], repeats):
        require(main.keys() == repeat.keys(), f"{path}: task roster mismatch")
    rows = []
    for name in sorted(main):
        checksum, primary, reward = main[name]
        predictions = [primary]
        for repeat in repeats:
            other_checksum, prediction, _ = repeat[name]
            require(checksum == other_checksum, f"{name}: task checksum mismatch")
            require(primary.policy == prediction.policy, f"{name}: Bamboo settings mismatch")
            require(primary.prompt == prediction.prompt, f"{name}: prompt mismatch")
            predictions.append(prediction)
        row = distribution(predictions)
        row.update(task=name, task_checksum=checksum, policy=primary.policy, main_reward=reward)
        rows.append(row)
    return {
        "schema_version": 1,
        "method": "MC-OE",
        "adapter": adapter,
        "samples_per_task": len(jobs),
        "tasks": rows,
        "metrics": metrics(rows),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--adapter",
        required=True,
        choices=("state", "answer"),
        help="pre-verifier JSON state or final native ATIF text",
    )
    parser.add_argument("jobs", type=Path, nargs="+", help="primary job first, then repeats")
    args = parser.parse_args()
    try:
        report = evaluate(args.jobs, args.adapter)
    except (OSError, ValueError) as exc:
        parser.error(str(exc))
    print(json.dumps(report, indent=2, allow_nan=False))


if __name__ == "__main__":
    main()
