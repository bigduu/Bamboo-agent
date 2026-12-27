#!/usr/bin/env python3
"""Withhold one member's real upstream reply. Continue only SSE keepalives for up to 25 s."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import json
import os
from pathlib import Path
import time

from team_benchmark import fingerprint
from team_history_benchmark import ARMS
from team_latency import LatencyHandler
from team_recovery_benchmark import run
from team_recovery_probe import member_request, last_read

# Match both observed report stalls and the opening stall. The last trial
# is an unopened worker in a different task, without a second injected fault.
SCENARIOS = ((135, "clean_sum", "east.txt"), (136, "clean_reuse", "audit.txt"),
             (142, "drop", None), (407, "clean_join", None))
HOLD = 25


class SilentMember(LatencyHandler):
    def forward(self, index, message, body):
        meter = self.server.meter
        self.lost = False
        if (not self.is_root and member_request(message) and message.get("stream")
                and last_read(message["messages"]) == meter.stage):
            with meter.lock:
                if meter.lost_index is None:
                    self.lost = True
                    meter.lost_index = index
        start = time.monotonic()
        super().forward(index, message, body)
        if not self.lost:
            return
        # The provider has run normally and is included in metering. Never
        # send its answer, usage, or DONE to the CLI or to the scoring monitor.
        while time.monotonic() - start < HOLD:
            try:
                self.wfile.write(b": alive\n\n")
            except OSError:
                break
            time.sleep(.25)
        with meter.lock:
            self.progress["hold_end_ms"] = round((time.monotonic() - meter.first_request_at) * 1000, 2)

    def relay(self, line):
        if self.lost:
            self.observe_progress(line)
            with self.server.meter.lock:
                self.progress["withheld"] = True
        else:
            super().relay(line)


def execute(side, seed, case, stage):
    def setup(meter):
        meter.handler, meter.stage, meter.lost_index = SilentMember, stage, None

    item = run(side, seed, case, configure_meter=setup)
    item.update(stage=stage or "opening")
    return item


def capture(args):
    if not os.environ.get("TEAM_API_KEY"):
        raise ValueError("Set TEAM_API_KEY")
    args.output.mkdir(exist_ok=False)
    with ExitStack() as stack:
        sides, files = {}, {}
        for arm in ARMS:
            binary = getattr(args, arm).resolve(strict=True)
            sides[arm] = argparse.Namespace(binary=binary, url=args.url, model=args.model,
                                           latency=True, auto_review=True, timeout=76, limit=22)
            files[arm] = stack.enter_context((args.output / (arm + ".jsonl")).open("x"))
            header = dict(schema="team-stall-v1", model=args.model, hold=HOLD, jobs=2, limit=22,
                          timeout=76, scenarios=SCENARIOS, binary_sha256=fingerprint(binary))
            print(json.dumps(header), file=files[arm], flush=True)
        pool = stack.enter_context(ThreadPoolExecutor(2))
        for i, scenario in enumerate(SCENARIOS):
            order = ARMS if i % 2 == 0 else ARMS[::-1]
            pending = {arm: pool.submit(execute, sides[arm], *scenario) for arm in order}
            for arm, future in pending.items():
                trial = future.result()
                print(json.dumps(trial), file=files[arm], flush=True)
                row = trial["row"]
                print(arm, *scenario, row["answer_status"], row["requests"], row["tokens"],
                      row["seconds"], sum(bool(c.get("withheld")) for c in row["calls"]), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("before", "after", "output"):
        parser.add_argument("--" + name, type=Path, required=True)
    parser.add_argument("--url", required=True)
    parser.add_argument("--model", required=True)
    capture(parser.parse_args())
