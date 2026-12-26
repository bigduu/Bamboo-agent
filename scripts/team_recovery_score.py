"""Matched live recovery metrics. Keep failures, non-injections and missing usage visible."""

import argparse
import json
from pathlib import Path
from statistics import mean, median

from team_recovery_benchmark import CASES, schedule


def read(paths):
    header, rows = None, {}
    for path in paths:
        with path.open() as source:
            meta = json.loads(next(source))
            if meta.get("schema") != "team-recovery-v1":
                raise ValueError("Invalid recovery capture schema")
            seeds = meta.pop("seeds")
            if not seeds or len(set(seeds)) != len(seeds):
                raise ValueError("Expected distinct seeds")
            if header is not None and meta != header:
                raise ValueError("Inconsistent run configuration within an arm")
            header = meta
            expected = set(schedule(seeds))
            for line in source:
                r = json.loads(line)
                key = (r["seed"], r["case"])
                if key in rows or key not in expected or r["kind"] != CASES[r["case"]]:
                    raise ValueError("Duplicate or unexpected trial")
                expected.remove(key)
                # An interrupted call can cost tokens without a usage trailer. The
                # successful calls must still be on the one declared route.
                if r["row"]["routes"] and r["row"]["routes"] != [meta["model"]]:
                    raise ValueError("Unexpected model route")
                rows[key] = r
            if expected:
                raise ValueError("Incomplete trial group")
    return header, rows


def success(record):
    row = record["row"]
    return bool(row.get("recovery", {}).get("verified") and row["correct"]
                and row["last_reply_matches_cli"] and not row["root_read"]
                and row["exit_code"] == 0 and not row["timeout"] and not row["cap"]
                and row["routes"] and row["effort_match"] and not row.get("evidence_error"))


def usage(row):
    calls = row["calls"]
    if (row["tokens"] is None or not calls or any(c["status"] != 200 or c["counts"] is None for c in calls)
            or not row["effort_match"] or not row["model_match"]):
        return None
    if sum(c["counts"][2] for c in calls) != row["tokens"]:
        raise ValueError("Inconsistent usage")
    return row["tokens"]


def observations(rows):
    for (seed, case), item in rows.items():
        if case.startswith("clean_"):
            continue
        control = rows[seed, "clean_" + item["kind"]]
        row, reference = item["row"], control["row"]
        proof = row.get("recovery", {})
        # Loss of the local audit trail must never remove an actual injection
        # from the failure count. Only affirmative non-exposure can exclude it.
        exposed = bool(item["injected"] and proof.get("exposed", True))
        measured = usage(row)
        baseline = usage(reference)
        paired = exposed and measured is not None and baseline is not None
        yield dict(seed=seed, case=case, target=item["target"], injected=item["injected"],
                   missing_proof=not proof,
                   exposed=exposed, correct=row["correct"], verified=proof.get("verified"),
                   recovered=success(item) if exposed else None, control_success=success(control),
                   tokens=measured, control_tokens=baseline, seconds=row["seconds"],
                   control_seconds=reference["seconds"], requests=row["requests"],
                   extra_tokens=measured - baseline if paired else None,
                   extra_seconds=round(row["seconds"] - reference["seconds"], 3) if exposed else None,
                   extra_active_seconds=active_delta(row, reference) if exposed else None,
                   tool_errors=proof.get("tool_errors"), invalid_waits=proof.get("invalid_waits"))


def active_delta(row, control):
    if row["first_request_s"] is None or control["first_request_s"] is None:
        return None
    return round(row["seconds"] - row["first_request_s"] - control["seconds"] + control["first_request_s"], 3)


def aggregate(samples):
    result = {}
    for case in CASES:
        if case.startswith("clean_"):
            continue
        cases = [item for item in samples if item["case"] == case]
        exposed = [item for item in cases if item["exposed"]]
        measured = [item for item in exposed if item["extra_tokens"] is not None]
        successes = sum(item["recovered"] for item in exposed)
        cells = dict(scheduled=len(cases), injected=sum(item["injected"] for item in cases),
                     exposed=len(exposed), recovered=successes, measured=len(measured),
                     success_rate=successes / len(exposed) if exposed else None,
                     answer_only=sum(item["correct"] and not item["recovered"] for item in exposed),
                     missing_proof=sum(item["missing_proof"] for item in exposed),
                     control_failures=sum(not item["control_success"] for item in exposed))
        for key in ("extra_tokens", "extra_seconds", "extra_active_seconds"):
            values = [s[key] for s in exposed if s[key] is not None]
            for fn in (mean, median):
                cells[fn.__name__ + "_" + key] = round(fn(values), 3) if values else None
        result[case] = cells
    return result


def compare(before, after):
    arms = {"before": read(before), "after": read(after)}
    (old, left), (new, right) = arms.values()
    if ({k: v for k, v in old.items() if k != "binary_sha256"}
            != {k: v for k, v in new.items() if k != "binary_sha256"}
            or left.keys() != right.keys() or any(left[k]["target"] != right[k]["target"] for k in left)):
        raise ValueError("Unmatched capture design")
    output = {}
    for arm, (meta, rows) in arms.items():
        samples = list(observations(rows))
        controls = [item for (_, case), item in rows.items() if case.startswith("clean_")]
        output[arm] = dict(**meta, control_count=len(controls),
                           successful_controls=sum(map(success, controls)), trials=len(rows),
                           known_tokens=sum(r["row"]["known_tokens"] or 0 for r in rows.values()),
                           missing_usage=sum(usage(r["row"]) is None for r in rows.values()),
                           by_fault=aggregate(samples),
                           valid_control=aggregate([s for s in samples if s["control_success"]]),
                           recovered_cost=aggregate([s for s in samples if s["control_success"] and s["recovered"]]),
                           samples=samples)
    common = {(r["seed"], r["case"]) for r in output["before"]["samples"] if r["exposed"]}
    common &= {(r["seed"], r["case"]) for r in output["after"]["samples"] if r["exposed"]}
    healthy = common.copy()
    for arm in output.values():
        healthy &= {(s["seed"], s["case"]) for s in arm["samples"] if s["control_success"]}
    for arm in output.values():
        arm["paired"] = aggregate([s for s in arm["samples"] if (s["seed"], s["case"]) in common])
        arm["paired_valid_control"] = aggregate([s for s in arm["samples"] if (s["seed"], s["case"]) in healthy])
    return output


def frame_summary(path):
    """Score a separate triple with a shared clean run. Never pool with the CLI A/B."""
    with path.open() as source:
        meta = json.loads(next(source))
        if meta.get("schema") != "team-frame-v1":
            raise ValueError("Invalid frame capture schema")
        seeds = meta["seeds"]
        if not seeds or len(set(seeds)) != len(seeds):
            raise ValueError("Expected distinct frame seeds")
        want = {(seed, arm) for seed in seeds for arm in ("clean", "cut", "guard")}
        rows = {}
        for line in source:
            item = json.loads(line)
            key = item["seed"], item["arm"]
            case = "clean_sum" if item["arm"] == "clean" else "truncate"
            if key not in want or item["case"] != case or item["kind"] != "sum":
                raise ValueError("Unexpected frame trial")
            if item["row"]["routes"] and item["row"]["routes"] != [meta["model"]]:
                raise ValueError("Unexpected frame model route")
            want.remove(key)
            rows[key] = item
        if want:
            raise ValueError("Incomplete frame trial group")
    clean = {seed: rows[seed, "clean"] for seed in seeds}
    result = dict(**meta, trials=len(rows), successful_controls=sum(map(success, clean.values())),
                  known_tokens=sum(r["row"]["known_tokens"] or 0 for r in rows.values()),
                  missing_usage=sum(usage(r["row"]) is None for r in rows.values()))
    for arm in ("cut", "guard"):
        cases = []
        for seed in seeds:
            trial = rows[seed, arm]
            if trial["target"] != clean[seed]["target"]:
                raise ValueError("Unmatched frame target")
            case = next(observations({(seed, "clean_sum"): clean[seed], (seed, "truncate"): trial}))
            cases.append(case)
        result[arm] = dict(by_fault=aggregate(cases)["truncate"],
                           valid_control=aggregate([s for s in cases if s["control_success"]])["truncate"],
                           samples=cases)
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--before", type=Path, nargs="+", required=True)
    parser.add_argument("--after", type=Path, nargs="+", required=True)
    parser.add_argument("--frame", type=Path)
    args = parser.parse_args()
    report = compare(args.before, args.after)
    if args.frame:
        report["frame"] = frame_summary(args.frame)
    print(json.dumps(report, indent=2))
