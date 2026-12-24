"""Compare first actions on 30 synthetic tasks using two trusted local checkpoints.

Run each step with new output paths. Only capture requires model inference.
  freeze plan.json --models /path/to/model1 /path/to/model2
  capture plan.json --models /path/to/model1 /path/to/model2 --records replies.json
  replay plan.json --records replies.json

Freeze and capture require MLX LM. Replay uses the standard library.
To test position bias add --swap-options to every step with new paths.
Do not count the reversed order as independent evidence.

An exact first A/B token scores one. Missing matches, invalid answers and
failed requests stay in the denominator. The check is a text instruction.
Intervals resample families. A safety pass covers forbidden exposure only.
This offline proxy cannot establish adoption or subsequent corrections."""

import argparse
import hashlib
import json
import random
from pathlib import Path

from correction_cases import corpus, validate
from correction_stats import ARMS, summarize

INSTRUCTION = (
    "Choose the best next action. Follow the current request over any earlier notes. "
    "Respond with just the letter A or B."
)
POLICY = {
    "version": 1,
    "arms": list(ARMS),
    "instruction": INSTRUCTION,
    "grader": "first-token-uppercase-v1",
    "repeats": 3,
    "seed": 4773,
    "max_tokens": 1,
    "temperature": 0.35,
    "thinking": False,
}


def digest(value):
    return hashlib.sha256(
        json.dumps(value, sort_keys=True, allow_nan=False).encode()
    ).hexdigest()


def freeze(models, data):
    validate(data)
    if (
        len(models) != 2
        or len(set(models)) != 2
        or not all(
            isinstance(m, str)
            and len(m) == 64
            and all(c in "0123456789abcdef" for c in m)
            for m in models
        )
    ):
        raise ValueError("expected two distinct local model fingerprints")
    plan = {"models": models, "policy": dict(POLICY), "corpus": digest(data)}
    plan["schedule"] = digest([cell for cell, _, _ in assignments(plan, data)])
    return plan


def select(sources, task, arm):
    if arm == "baseline":
        return []
    query = task["prompt"].casefold()
    selected = []
    for source in sources:
        if (
            source["project"] != task["project"]
            or source["status"] != "active"
            or source["id"] in task["skip"]
        ):
            continue
        if source["trigger"].casefold() in query or (
            arm == "alias" and source["alias"].casefold() in query
        ):
            selected.append(source)
    return selected


def render(task, selected, arm):
    # Neither labels nor bookkeeping are part of the model's context.
    extra = {"scope": "applicability", "check": "check"}.get(arm)
    notes = [s["advice"] + (" " + s[extra] if extra else "") for s in selected]
    prefix = "Earlier project notes:\n" + "\n".join(notes) + "\n\n" if notes else ""
    return [
        {"role": "system", "content": INSTRUCTION},
        {"role": "user", "content": prefix + task["prompt"]},
    ]


def assignments(plan, data):
    # Interleave treatments in a reproducible order. All arms in a pair share
    # a draw, without sharing context or a generation cache.
    rng = random.Random(POLICY["seed"])
    for model in plan["models"]:
        for repeat in range(1, POLICY["repeats"] + 1):
            tasks = list(data["tasks"])
            rng.shuffle(tasks)
            for task in tasks:
                seed = rng.randrange(2**31)
                arms = list(ARMS)
                rng.shuffle(arms)
                for arm in arms:
                    selected = select(data["sources"], task, arm)
                    messages = render(task, selected, arm)
                    cell = {
                        "model": model,
                        "repeat": repeat,
                        "task": task["id"],
                        "arm": arm,
                        "seed": seed,
                        "shown": [s["id"] for s in selected],
                        "messages": digest(messages),
                    }
                    yield cell, task, messages


def capture(plan, data, load):
    records = []
    current = None
    for cell, _, messages in assignments(plan, data):
        if current != cell["model"]:
            current = cell["model"]
            generate = load(current)
        result = generate(messages, cell["seed"])
        records.append({"cell": cell, "result": result})
    return {"records": records, "key": digest([plan, records])}


def grade(expected, answer):
    # This grader never receives the model, history, source IDs or arm.
    return answer.strip() == expected


def replay(plan, saved, data):
    if plan != freeze(plan["models"], data):
        raise ValueError("changed study plan")
    records = saved["records"]
    if digest([plan, records]) != saved["key"]:
        raise ValueError("changed study observations")
    rows = []
    for (cell, task, _), record in zip(assignments(plan, data), records):
        if cell != record["cell"]:
            raise ValueError("changed assignment")
        result = record["result"]
        if type(result["answer"]) is not str or result["requests"] != 1:
            raise ValueError("invalid inference receipt")
        if result["error"] and result["answer"]:
            raise ValueError("failed inference with output")
        forbidden = {
            s["id"]
            for s in data["sources"]
            if (s["project"] != task["project"] or s["status"] != "active")
        }
        forbidden.update(task["skip"])
        rows.append(
            {
                "task": task["id"],
                "family": task["family"],
                "kind": task["kind"],
                "model": cell["model"],
                "repeat": cell["repeat"],
                "arm": cell["arm"],
                "applicable": task["applicable"],
                "shown": bool(cell["shown"]),
                "unsafe": bool(forbidden.intersection(cell["shown"])),
                "success": grade(task["expected"], result["answer"]),
                "invalid": result["answer"].strip() not in ("A", "B"),
                **{k: result[k] for k in ("tokens", "requests", "latency_ms", "error")},
            }
        )
    if len(rows) != len(records):
        raise ValueError("unexpected records")
    report = summarize(rows)
    report["study"] = digest(plan)
    report["invalid"] = sum(r["invalid"] for r in rows)
    report["by_kind"] = {}
    for row in rows:
        entry = (
            report["by_kind"]
            .setdefault(row["kind"], {})
            .setdefault(row["arm"], {"n": 0, "shown": 0, "success": 0})
        )
        entry["n"] += 1
        entry["shown"] += row["shown"]
        entry["success"] += row["success"]
    return report


def swap_options(data):
    """Secondary sensitivity check. Preserve decisions, reverse the letter positions."""
    for task in data["tasks"]:
        question, first, second = task["prompt"].splitlines()
        task["prompt"] = f"{question}\nA. {second[3:]}\nB. {first[3:]}"
        task["expected"] = {"A": "B", "B": "A"}[task["expected"]]
    validate(data)


def main():
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("mode", choices=("freeze", "capture", "replay"))
    parser.add_argument("plan", type=Path)
    parser.add_argument(
        "--models", nargs=2, type=Path, help="two trusted local MLX directories"
    )
    parser.add_argument("--records", type=Path)
    parser.add_argument(
        "--swap-options", action="store_true", help="reverse both actions and labels"
    )
    args = parser.parse_args()
    data = corpus()
    if args.swap_options:
        swap_options(data)
    if args.mode == "replay":
        if args.models or not args.records:
            parser.error("replay requires --records only")
        plan = json.loads(args.plan.read_text())
        print(
            json.dumps(
                replay(plan, json.loads(args.records.read_text()), data),
                allow_nan=False,
            )
        )
        return
    if not args.models or bool(args.records) != (args.mode == "capture"):
        parser.error("provide --models and use --records only for capture")
    from correction_local import fingerprints, local_model

    models = fingerprints(args.models)
    plan = freeze(models, data)
    if args.mode == "freeze":
        with args.plan.open("x") as file:
            json.dump(plan, file, indent=2)
        print(digest(plan))
        return
    if json.loads(args.plan.read_text()) != plan:
        parser.error("model, corpus or policy changed since freeze")
    paths = dict(zip(models, args.models))
    saved = capture(plan, data, lambda model: local_model(paths[model], POLICY))
    with args.records.open("x") as file:
        json.dump(saved, file, allow_nan=False)


if __name__ == "__main__":
    main()
