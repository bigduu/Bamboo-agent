"""Matched live recovery metrics. Keep failures, non-injections and missing usage visible."""

import argparse
from collections import Counter
import json
from pathlib import Path
from statistics import mean, median

import team_latency
from team_context import context_outcomes
from team_recovery_benchmark import CASES, auto_schedule, schedule


def read(paths):
    header, rows = None, {}
    for path in paths:
        with path.open() as source:
            meta = json.loads(next(source))
            if meta.get("schema") not in ("team-recovery-v1", "team-review-v1", "team-auto-review-v1", "team-transfer-v1"):
                raise ValueError("Invalid recovery capture schema")
            seeds = meta.pop("seeds")
            if not seeds or len(set(seeds)) != len(seeds):
                raise ValueError("Expected distinct seeds")
            if header is not None and meta != header:
                raise ValueError("Inconsistent run configuration within an arm")
            header = meta
            if meta["schema"] in ("team-auto-review-v1", "team-transfer-v1"):
                expected = set(auto_schedule(seeds, meta["schema"] == "team-transfer-v1"))
            else:
                expected = set(schedule(seeds, meta["schema"] == "team-review-v1"))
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


def aggregate(samples, cases_to_score=CASES):
    result = {}
    for case in cases_to_score:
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


def review_outcomes(rows):
    """Count controls and confirmed faults separately, including incomplete recoveries."""
    result = {}
    for case in ("clean_reuse", "skip_review", "new_worker"):
        records = [item for (_, name), item in rows.items() if name == case and (
            case == "clean_reuse" or item["injected"] and item["row"].get("recovery", {}).get("exposed", True))]
        proofs = [item["row"].get("recovery", {}) for item in records]
        result[case] = dict(
            trials=len(records), strict_success=sum(map(success, records)),
            correct_answer=sum(r["row"]["correct"] for r in records),
            missing_evidence=sum(not p for p in proofs),
            trials_with_rejection=sum(bool(p.get("guard_errors")) for p in proofs),
            rejections=sum(p.get("guard_errors", 0) for p in proofs),
            extra_members=sum(p.get("launch_count", 0) > 2 for p in proofs),
            incomplete_reports=sum(any(not ok for ok in p.get("reported", {}).values()) for p in proofs),
            **{k: sum(p.get(k) is True for p in proofs)
               for k in ("prevented", "redirected", "review_read", "original_followup")})
    return result


def auto_outcomes(rows):
    """Separate user intent, guard activity, formatting, value accuracy and final success."""
    groups = {
        "ordinary": [s for s in rows.values() if s["kind"] != "reuse"],
        "review_control": [s for s in rows.values() if s["case"] == "clean_reuse"],
        "all_clean": [s for s in rows.values() if s["case"].startswith("clean_")],
        "review_requested": [s for s in rows.values() if s["kind"] == "reuse"],
    }
    scores = {}
    for name, entries in groups.items():
        samples = [s["row"] for s in entries]
        proofs = [s.get("recovery", {}) for s in samples]
        first, final = Counter(), Counter()
        for trial in entries:
            targets = {"reuse": ["base", "audit", "delta"], "sum": ["east", "west"],
                       "join": ["items", "rates"]}[trial["kind"]]
            for label in targets:
                evidence = trial["row"].get("member_evidence", {}).get(label + ".txt") or {}
                first[evidence.get("first", "missing")] += 1
                final[evidence.get("final", "missing")] += 1
        data = dict(trials=len(entries), strict_success=sum(map(success, entries)),
                    correct_answer=sum(s["correct"] for s in samples),
                    observed=sum("review_seen" in p for p in proofs),
                    activated=sum(p.get("review_seen") is True for p in proofs),
                    rejected=sum(bool(p.get("guard_errors")) for p in proofs),
                    expected_reports=sum(first.values()), first_reports=dict(first), final_reports=dict(final))
        for label, values in (
            ("tokens", [usage(s) for s in samples]),
            ("requests", [s["requests"] for s in samples]),
            ("seconds", [s["seconds"] for s in samples]),
            ("active_seconds", [s["seconds"] - s["first_request_s"] for s in samples
                                if s["first_request_s"] is not None]),
            ("root_calls", [sum(c.get("route") == "root" for c in s["calls"]) for s in samples]),
        ):
            measured = [v for v in values if v is not None]
            data[label] = dict(measured=len(measured), mean=round(mean(measured), 3) if measured else None,
                               median=round(median(measured), 3) if measured else None)
        scores[name] = data
    return scores


def delivery_outcomes(rows):
    """Separate raw provider drafts, host-validated results, and proof of final receipt."""
    groups = {}
    for case in ("clean", *sorted({c for _, c in rows if not c.startswith("clean_")})):
        trials = [t for (_, name), t in rows.items() if (name.startswith("clean_") if case == "clean" else name == case)]
        result = Counter(trials=len(trials), expected=0, raw_observed=0, raw_exact=0, exact_validated=0,
                         normalized=0, retried=0, confirmed=0, redelivered_trials=0, redelivered_frames=0,
                         delivered_by_replay=0, strict_confirmed=0)
        for t in trials:
            proof = t["row"].get("recovery", {})
            names = team_latency.FILES[t["kind"]]
            result["expected"] += len(names)
            raw = proof.get("raw_first", {})
            validated = proof.get("formats", {})
            for name in names:
                result["raw_observed"] += name in raw
                result["raw_exact"] += raw.get(name) is True
                result["exact_validated"] += name in validated
                for field in ("normalized", "retried"):
                    result[field] += validated.get(name, {}).get(field) is True
            confirmed = proof.get("confirmed") is True and proof.get("receipt_count") == len(names)
            replayed = proof.get("redeliveries", 0)
            result["confirmed"] += confirmed
            result["redelivered_trials"] += bool(replayed)
            result["redelivered_frames"] += replayed
            result["delivered_by_replay"] += proof.get("source", {}).get(t["target"]) == "redelivery"
            exposed = case == "clean" or (t["injected"] and proof.get("exposed") is True)
            result["strict_confirmed"] += bool(exposed and confirmed and success(t)
                                               and all(name in validated for name in names))
        groups[case] = dict(result)
    return groups


def compare(before, after):
    arms = {"before": read(before), "after": read(after)}
    (old, left), (new, right) = arms.values()
    if ({k: v for k, v in old.items() if k != "binary_sha256"}
            != {k: v for k, v in new.items() if k != "binary_sha256"}
            or left.keys() != right.keys() or any(left[k]["target"] != right[k]["target"] for k in left)):
        raise ValueError("Unmatched capture design")
    review = old["schema"] in ("team-review-v1", "team-auto-review-v1")
    transfer = old["schema"] == "team-transfer-v1"
    faults = ("budget", "truncate", "drop") if transfer else ("skip_review", "new_worker") if review else CASES

    def summarize(samples):
        return aggregate(samples, faults)

    automatic = transfer or old["schema"] == "team-auto-review-v1"
    if automatic:
        for key, trial in left.items():
            signature = trial.get("prompt_sha256")
            if not signature or signature != right[key].get("prompt_sha256"):
                raise ValueError("Unmatched auto-review prompt")
        for entries in (left, right):
            for (seed, case), trial in entries.items():
                if trial["prompt_sha256"] != entries[seed, "clean_" + trial["kind"]]["prompt_sha256"]:
                    raise ValueError("Different fault and clean prompts")

    output = {}
    for arm, (meta, rows) in arms.items():
        samples = list(observations(rows))
        controls = [item for (_, case), item in rows.items() if case.startswith("clean_")]
        output[arm] = dict(**meta, control_count=len(controls),
                           successful_controls=sum(map(success, controls)), trials=len(rows),
                           known_tokens=sum(r["row"]["known_tokens"] or 0 for r in rows.values()),
                           missing_usage=sum(usage(r["row"]) is None for r in rows.values()),
                           by_fault=summarize(samples),
                           valid_control=summarize([s for s in samples if s["control_success"]]),
                           recovered_cost=summarize([s for s in samples if s["control_success"] and s["recovered"]]),
                           samples=samples)
        if review:
            output[arm]["review"] = review_outcomes(rows)
        if automatic:
            output[arm]["automatic"] = auto_outcomes(rows)
            traced = meta.get("latency") and any(c.get("context") for t in rows.values() for c in t["row"]["calls"])
            if traced or any("raw_first" in t["row"].get("recovery", {}) for t in rows.values()):
                output[arm]["delivery"] = delivery_outcomes(rows)
            if meta.get("latency"):
                output[arm]["latency"] = team_latency.summarize(list(rows.values()))
                if traced:
                    output[arm]["context"] = context_outcomes(rows, team_latency.FILES)
    common = {(r["seed"], r["case"]) for r in output["before"]["samples"] if r["exposed"]}
    common &= {(r["seed"], r["case"]) for r in output["after"]["samples"] if r["exposed"]}
    healthy = common.copy()
    for arm in output.values():
        healthy &= {(s["seed"], s["case"]) for s in arm["samples"] if s["control_success"]}
    for arm in output.values():
        arm["paired"] = summarize([s for s in arm["samples"] if (s["seed"], s["case"]) in common])
        arm["paired_valid_control"] = summarize([s for s in arm["samples"] if (s["seed"], s["case"]) in healthy])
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
