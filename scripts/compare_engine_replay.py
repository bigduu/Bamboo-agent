"""Find the first differing field in two offline native_replay_report logs."""

import argparse
import json
from pathlib import Path
import re
import sys


MARKER = "BAMBOO_REPLAY "
REQUEST = ("model", "output_limit", "capabilities", "transcript")
STAGES = (
    ("request", REQUEST),
    ("dispatch", ("call", "permissions")),
    ("followup", REQUEST),
    ("events", ("order",)),
    ("persisted", ("transcript",)),
    ("terminal", ("status",)),
)


def unique_object(pairs):
    obj = dict(pairs)
    if len(obj) != len(pairs):
        raise ValueError("duplicate replay field")
    return obj


def fingerprint(value):
    return isinstance(value, str) and re.fullmatch("[0-9a-f]{64}", value)


def load(path):
    with path.open(encoding="utf-8") as stream:
        records = [line[len(MARKER):] for line in stream if line.startswith(MARKER)]
    if len(records) != 1:
        raise ValueError("expected exactly one native replay record per log")
    record = json.loads(records[0], object_pairs_hook=unique_object)
    if (
        not isinstance(record, dict)
        or set(record) != {"version", "case", "input", "steps"}
        or type(record["version"]) is not int
        or record["version"] != 1
        or record["case"] != "frozen-read"
        or not fingerprint(record["input"])
    ):
        raise ValueError("incompatible native replay record")
    steps = record["steps"]
    if not isinstance(steps, list) or len(steps) != len(STAGES):
        raise ValueError("incomplete native replay")
    for step, (stage, fields) in zip(steps, STAGES):
        if (
            not isinstance(step, dict) or set(step) != {"stage", *fields}
            or step["stage"] != stage or not all(fingerprint(step[k]) for k in fields)
        ):
            raise ValueError(f"invalid or out-of-order replay stage, expected {stage}")
    return record


def compare(baseline, candidate):
    if baseline["input"] != candidate["input"]:
        raise ValueError("replay input mismatch")
    for a, b, (stage, fields) in zip(baseline["steps"], candidate["steps"], STAGES):
        for field in fields:
            if a[field] != b[field]:
                return {"stage": stage, "field": field}
    return None


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("baseline", type=Path)
    parser.add_argument("candidate", type=Path)
    args = parser.parse_args()
    try:
        baseline, candidate = load(args.baseline), load(args.candidate)
        difference = compare(baseline, candidate)
    except (OSError, ValueError, RecursionError):
        # Never interpolate either log, its field names or third-party exceptions.
        parser.error("invalid, incomplete or incompatible native replay logs")
    print(json.dumps({
        "version": 1,
        "case": baseline["case"],
        "input": baseline["input"],
        "first_difference": difference,
    }))
    return int(difference is not None)


if __name__ == "__main__":
    sys.exit(main())
