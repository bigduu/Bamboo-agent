"""Offline contract checks for the CLI tool-round benchmark."""

import runpy
import tempfile
import unittest
from pathlib import Path

probe = runpy.run_path(
    str(Path(__file__).resolve().parents[1] / "benchmark_tool_rounds.py")
)


class ToolRounds(unittest.TestCase):
    def test_command_batch_and_mixed_barrier_have_distinct_scheduling(self):
        with tempfile.TemporaryDirectory() as root:
            plan = probe["batches"](Path(root), 1, False)
            self.assertEqual(
                plan[2],
                [
                    ("exec_command", {"cmd": f"/bin/sleep {delay}"})
                    for delay in (0.2, 0.3, 0.4)
                ],
            )
            # The mixed batch uses an opaque command, never a retired schema key.
            name, args = plan[3][2]
            self.assertEqual(name, "exec_command")
            self.assertEqual(set(args), {"cmd"})
            self.assertIn("&&", args["cmd"])

    def test_only_executing_lifecycles_count_as_overlapping(self):
        ids = ["a", "b"]

        def measure(order):
            events = []
            for index, (key, kind) in enumerate(order):
                event = {"tool_call_id": key, "type": kind}
                if kind in ("begin", "finished"):
                    event.update(type="tool_lifecycle", phase=kind)
                    if kind == "finished":
                        event["elapsed_ms"] = 100 if key == "a" else 500
                events.append((index / 1000, event))
            return probe["lifecycles"](ids, events, mixed=False)

        starts = [("a", "tool_start"), ("b", "tool_start"), ("a", "begin")]
        serial = starts + [("a", "finished"), ("b", "begin"), ("b", "finished")]
        complete = [("a", "tool_complete"), ("b", "tool_complete")]
        self.assertEqual(measure(serial + complete)["peak"], 1)
        overlap = starts + [("b", "begin"), ("a", "finished")]
        late = measure(overlap + [("b", "finished")] + complete)
        self.assertEqual(late["peak"], 2)
        self.assertFalse(late["first_complete_before_last_finish"])
        early = measure(overlap + [complete[0], ("b", "finished"), complete[1]])
        self.assertTrue(early["first_complete_before_last_finish"])
        self.assertAlmostEqual(early["finish_to_complete_ms"][0], 1)
        self.assertEqual(early["lifecycle_ms"], [100, 500])
        for broken in (
            serial[:-1] + complete,
            serial + complete[::-1],
            serial + complete + complete,
            starts + [("a", "begin")] + serial[3:] + complete,
            overlap + complete + [("b", "finished")],
        ):
            with self.assertRaises(RuntimeError):
                measure(broken)

    def test_barrier_requires_finished_reads_and_a_finished_command(self):
        ids = ["r1", "r2", "write", "r3", "r4"]

        def lifecycle(key):
            return [
                (0, {"type": "tool_start", "tool_call_id": key}),
                (1, {"type": "tool_lifecycle", "phase": "begin", "tool_call_id": key}),
                (
                    2,
                    {
                        "type": "tool_lifecycle",
                        "phase": "finished",
                        "tool_call_id": key,
                    },
                ),
                (3, {"type": "tool_complete", "tool_call_id": key}),
            ]

        events = [event for key in ids for event in lifecycle(key)]
        self.assertEqual(probe["lifecycles"](ids, events, mixed=True)["peak"], 1)
        for offset in (8, 12):
            crossed = list(events)
            crossed.insert(offset - 2, crossed.pop(offset))
            with self.assertRaisesRegex(RuntimeError, "crossed"):
                probe["lifecycles"](ids, crossed, mixed=True)

    def test_confirmation_can_precede_or_follow_the_next_request(self):
        request = "OpenAI request protocol="
        deferred = 'phase="observation_intent_deferred"'
        confirmed = 'phase="observation_confirmed"'
        log = request.join(
            [
                "setup",
                deferred + "lock1",
                "commit1" + confirmed + deferred + "lock2 commit2" + confirmed,
                "ordinary lock3 commit3",
                "shutdown",
            ]
        )
        spans = probe["persistence_spans"](log, 3)
        self.assertIn("commit1", spans[1])
        self.assertNotIn("commit1", spans[2])
        self.assertIn("commit2", spans[2])
        self.assertNotIn("commit2", spans[1])
        self.assertEqual(spans[3], "ordinary lock3 commit3")
        for bad in (
            log.replace(confirmed, "", 1),
            log.replace(confirmed, confirmed * 2, 1),
            log.replace(deferred, "", 1),
            log + confirmed,
        ):
            with self.assertRaises(RuntimeError):
                probe["persistence_spans"](bad, 3)

    def test_read_commits_must_match_the_observed_path(self):
        for paired, expected in [(True, 1), (False, 2)]:
            row = dict(
                batch=1,
                paired_checkpoint=paired,
                empty_inbox_checks=1,
                commits=expected,
                full_lock_acquisitions=expected,
            )
            probe["check_read_checkpoint"](row)
            for change in (
                dict(commits=0),
                dict(paired_checkpoint=not paired),
                dict(full_lock_acquisitions=expected + 1),
                dict(empty_inbox_checks=0),
            ):
                with self.assertRaises(RuntimeError):
                    probe["check_read_checkpoint"]({**row, **change})
