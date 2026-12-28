"""Live Bamboo recovery trials. Send only synthetic assignments to a trusted provider."""

import argparse
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import os
from pathlib import Path
import sys

import team_latency
from team_benchmark import fingerprint, trial
from team_gateway import Meter
from team_recovery_probe import Probe, RecoveryHandler

CASES = {"budget": "sum", "truncate": "sum", "drop": "sum",
         "skip_review": "reuse", "new_worker": "reuse",
         "clean_sum": "sum", "clean_join": "join", "clean_reuse": "reuse"}


def auto_schedule(seeds, transfers=False):
    for i, seed in enumerate(seeds):
        order = (["clean_sum", "budget", "truncate", "drop"] if transfers else
                 ["clean_sum" if seed % 2 else "clean_join", "clean_reuse", "skip_review", "new_worker"])
        offset = i % len(order)
        yield from ((seed, item) for item in order[offset:] + order[:offset])


def schedule(seeds, review=False):
    order = ["clean_sum", "budget", "truncate", "drop", "clean_reuse", "skip_review", "new_worker"]
    if review:
        order = order[-3:]
    for i, seed in enumerate(seeds):
        if review:
            offset = i % len(order)
            yield from ((seed, item) for item in order[offset:] + order[:offset])
            continue
        for case in reversed(order) if i % 2 else order:
            yield seed, case


def run(args, seed, case, *, frame_check=None, history=None, configure_meter=None):
    kind = CASES[case]
    target = {"skip_review": "audit.txt", "new_worker": "delta.txt"}.get(
        case, "east.txt" if seed % 2 else "west.txt")
    meter = Meter(args.url, args.model, os.environ["TEAM_API_KEY"], args.limit)
    review = getattr(args, "review", False)
    auto = getattr(args, "auto_review", False)
    probe = Probe(case, target, frame_check, review=review or auto)
    meter.handler, meter.probe = RecoveryHandler, probe
    timed = getattr(args, "latency", False)
    if timed:
        team_latency.enable(meter, kind)
    if configure_meter:
        configure_meter(meter)
    row = trial(args.binary, kind, seed, args.model, meter, args.timeout, require_handoff=True,
                check_recovery=probe.check, review_contract=review, auto_review=auto, history=history)
    for i, call in enumerate(row["calls"]):
        call["route"], call["seconds"] = probe.timing.get(i, (None, None))
    if timed:
        team_latency.attach(meter, row)
    record = dict(seed=seed, case=case, kind=kind, target=target, injected=probe.injected,
                  cap_requested=probe.attempted, row=row)
    if auto:
        record["prompt_sha256"] = hashlib.sha256(meter.root_prompt.encode()).hexdigest()
    return record


def capture(args):
    args.binary = args.binary.resolve(strict=True)
    if not os.environ.get("TEAM_API_KEY"):
        raise ValueError("Set TEAM_API_KEY for the selected provider")
    if len(set(args.seeds)) != len(args.seeds):
        raise ValueError("Duplicate seed")
    header = dict(schema="team-recovery-v1", binary_sha256=fingerprint(args.binary),
                  model=args.model, seeds=args.seeds, limit=args.limit, timeout=args.timeout, jobs=args.jobs)
    if args.review:
        header["schema"] = "team-review-v1"
    with args.output.open("x") as out, ThreadPoolExecutor(args.jobs) as pool:
        print(json.dumps(header), file=out, flush=True)
        for record in pool.map(lambda pair: run(args, *pair), schedule(args.seeds, args.review)):
            print(json.dumps(record), file=out, flush=True)
            row = record["row"]
            print(record["seed"], record["case"], record["injected"], row["tokens"], row["seconds"],
                  row["answer_status"], row.get("recovery"), file=sys.stderr, flush=True)


def parse_args(description, *, allow_review=False):
    parser = argparse.ArgumentParser(description=description)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--model", required=True)
    parser.add_argument("--url", required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--seeds", type=int, nargs="+", default=[21, 22, 23])
    parser.add_argument("--limit", type=int, default=22)
    parser.add_argument("--timeout", type=int, default=180)
    parser.add_argument("--jobs", type=int, choices=(1, 2, 3), default=1)
    if allow_review:
        parser.add_argument("--review", action="store_true", help="Run the independent review triple per seed")
    return parser.parse_args()


def main():
    capture(parse_args(__doc__, allow_review=True))


if __name__ == "__main__":
    main()
