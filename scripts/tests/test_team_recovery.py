"""Offline contract checks. The recovery benchmark itself requires a real provider."""

import json
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from team_recovery_benchmark import schedule
from team_recovery_probe import (
    REISSUE, Probe, align_review_dispatches, chunks, delivery, inline_summary, last_read,
    mutate_dispatch, pack, receipt_audit, stream_text, tool_delivered,
)
from team_evidence import digest
from team_recovery_score import aggregate, compare, delivery_outcomes, frame_summary, observations, read, usage
sys.path.pop(0)


def delta(index, name, arguments):
    return {"choices": [{"index": 0, "delta": {"tool_calls": [
        {"index": index, "function": {"name": name, "arguments": arguments}}]}}]}


def call(name, args, cid="c"):
    return dict(role="assistant", tool_calls=[dict(id=cid, function=dict(name=name, arguments=json.dumps(args)))])


def sample(verified=True, tokens=20, seconds=5):
    counts = [tokens - 2, 2, tokens] if tokens is not None else None
    return dict(recovery=dict(verified=verified, exposed=True), tokens=tokens, seconds=seconds, first_request_s=1,
                correct=True, last_reply_matches_cli=True, root_read=False, exit_code=0, timeout=False, cap=False,
                model_match=bool(counts), effort_match=True, routes=["model"], requests=1,
                calls=[dict(status=200, counts=counts)])


def record(case, **kwargs):
    return dict(seed=1, kind="sum", case=case, target="east.txt", injected=not case.startswith("clean"),
                row=sample(**kwargs))


class RecoveryTests(unittest.TestCase):
    def test_review_mention_requires_two_receipts_and_exclusive_reads(self):
        launches = {"base.txt": "a", "delta.txt": "b"}
        assignments = [{"file": "base.txt"}, {"file": "delta.txt", "tagged": True}]
        owners = {"base.txt": {"a"}, "audit.txt": {"b"}, "delta.txt": {"a"}}
        align_review_dispatches(launches, assignments, owners)
        self.assertEqual(launches, {"base.txt": "a", "audit.txt": "b"})
        self.assertEqual(assignments[1], dict(file="audit.txt", mentioned_file="delta.txt", tagged=True))
        probe = Probe("new_worker", "delta.txt", review=True)
        probe.rerouted = "a"
        self.assertFalse(probe.prevented_dispatch("a", launches.get("delta.txt"), []))

    def test_never_infer_a_review_from_an_unproven_or_redirected_update(self):
        good = {"base.txt": {"a"}, "audit.txt": {"b"}, "delta.txt": {"a"}}
        pair = {"base.txt": "a", "delta.txt": "b"}
        for workers, owners, count in (
            (pair, {**good, "delta.txt": {"b"}}, 2),
            (pair, {**good, "delta.txt": {"a", "b"}}, 2),
            (pair, {**good, "audit.txt": set()}, 2),
            (pair, {**good, "audit.txt": {"a", "b"}}, 2),
            (pair, {**good, "base.txt": {"c"}}, 2),
            (pair, good, 3),
            ({**pair, "audit.txt": "c"}, good, 3),
            ({"base.txt": "a", "delta.txt": "a"}, good, 2),
        ):
            with self.subTest(workers=workers, owners=owners, count=count):
                launches = workers.copy()
                reports = [{"file": "delta.txt"} for _ in range(count)]
                align_review_dispatches(launches, reports, owners)
                self.assertEqual(launches, workers)
                self.assertTrue(all(item == {"file": "delta.txt"} for item in reports))

    def test_late_stream_cannot_replace_the_final_ack_or_supply_a_missing_one(self):
        probe = Probe("drop", "east.txt")
        frame = lambda text: [dict(choices=[dict(index=0, delta=dict(content=text))])]
        probe.root_turn([], 1)
        self.assertTrue(probe.capture_receipt(frame("old"), 1))
        probe.root_turn([dict(role="user", content="current")], 4)
        self.assertEqual(probe.raw_answer, "")
        self.assertFalse(probe.capture_receipt(frame("wrong"), 2))
        self.assertEqual(probe.raw_answer, "")
        self.assertTrue(probe.capture_receipt(frame("current"), 4))
        probe.root_turn([], 3)
        self.assertFalse(probe.capture_receipt(frame("late"), 3))
        self.assertEqual(probe.wire[0]["content"], probe.raw_answer)
        self.assertEqual(probe.late_root_streams, 2)

    def test_redelivery_needs_the_exact_faulted_copy_and_a_matching_wire_receipt(self):
        def notice(actor, code):
            text = (f"Runtime notification: child session \x60{actor}\x60 finished.\n\n"
                    '{"untrusted_text":"proof"}\n\nEND_RESULT\nRECEIPT ' + code)
            return dict(id=actor, role="user", content=text,
                        metadata=dict(runtime_kind="child_completion_resume", child_session_id=actor,
                                      child_status="completed", child_final_response_included=True))

        a, b = notice("a", "133700"), notice("b", "234567")
        copy = dict(role="user", content=REISSUE + a["content"],
                    metadata=dict(runtime_kind="child_result_redelivery", original_notice_id="a", child_session_id="a"))
        end = dict(role="assistant", content="final", metadata=dict(team_delivery=dict(
            confirmed=2, notice_ids=["a", "b"], redelivered=True)))
        messages = [a, b, copy, end]
        raw = "ACK 234567 133700\nfinal"

        def check(text=raw, wire=copy, original=digest(a["content"])):
            return delivery(messages, [b, wire], "a", {"content": "proof"}, {}, {}, set(), True,
                            original=original, model_reply=text)

        self.assertEqual(check(), "redelivery")
        probe = Probe("drop", "west.txt")
        probe.root_turn([a])
        self.assertEqual(probe.previous_notices, set())
        probe.root_turn([copy])

        def sibling(earlier, needs_repair=False):
            return delivery(messages, [copy], "a", {"content": "proof"}, {}, {}, set(), needs_repair,
                            original=digest(b["content"]), model_reply=raw, previous_notices=earlier)

        self.assertEqual(sibling(probe.previous_notices), "redelivery")
        self.assertIsNone(sibling(probe.previous_notices, needs_repair=True))
        self.assertIsNone(sibling(set()))
        self.assertIsNone(sibling({digest(a["content"][:-1])}))
        self.assertIsNone(check(original=None))
        self.assertIsNone(check(original=digest(b["content"])))
        self.assertIsNone(check(wire=dict(copy, content=copy["content"][:-1])))
        self.assertIsNone(check(wire=dict(copy, role="assistant")))
        for header in ["", "ACK 133700", "ACK 234567 234567", "ACK 234567 133701", "ACK 234567 133700 999999"]:
            self.assertIsNone(check(text=header + "\nfinal"))
        self.assertIsNone(check(text=raw + " extra"))
        copy["metadata"]["original_notice_id"] = "b"
        self.assertIsNone(sibling(probe.previous_notices))
        self.assertIsNone(check())
        end["metadata"]["team_delivery"]["notice_ids"] = ["a", "a"]
        self.assertFalse(receipt_audit(messages, raw)["confirmed"])

    def test_original_copy_is_observed_before_the_next_injection(self):
        text = "Runtime notification: child session \x60a\x60\n\nEVIDENCE=east.txt:456"
        probe = Probe("truncate", "east.txt")
        original = dict(role="user", content=text)
        replay = dict(role="user", content=REISSUE + text)
        self.assertTrue(probe.alter_notice([original.copy()]))
        self.assertIsNone(probe.retained_original)
        self.assertTrue(probe.alter_notice([original.copy(), replay]))
        self.assertTrue(probe.retained_original)
        self.assertFalse(probe.alter_notice([replay]))
        self.assertFalse(probe.retained_original)

    def test_integer_layout_needs_matching_receipts_and_does_not_prove_arithmetic(self):
        notices = [dict(role="user", id=key, content="RECEIPT " + code,
                        metadata=dict(runtime_kind="child_completion_resume"))
                   for key, code in [("a", "123050"), ("b", "040506")]]
        notices.append(dict(role="assistant", content="SUM=2,1,3", metadata=dict(
            team_delivery=dict(confirmed=2, notice_ids=["a", "b"], integer_layout_checked=True))))
        ok = "ACK 040506 123050\nSUM=2,1,3"
        proof = receipt_audit(notices, ok)
        self.assertTrue(proof["integer_layout_checked"])
        self.assertFalse(proof["totals_checked"])
        self.assertFalse(proof["matched_products_checked"])
        self.assertFalse(proof["late_correction"])
        evidence = notices[-1]["metadata"]["team_delivery"]
        evidence.update(matched_products_checked=True, late_correction=True)
        self.assertFalse(receipt_audit(notices, ok)["late_correction"])
        evidence["draft_retried"] = True
        self.assertTrue(receipt_audit(notices, ok)["late_correction"])
        self.assertTrue(receipt_audit(notices, ok)["matched_products_checked"])
        for changed in (ok.replace("040506", "123050"), ok[:-2], ok.replace(" 123050", "")):
            report = receipt_audit(notices, changed)
            self.assertFalse(report["integer_layout_checked"])
            self.assertFalse(report["matched_products_checked"])
            self.assertFalse(report["late_correction"])

    def test_wire_receipts_are_content_only_and_preserve_chunk_order(self):
        parts = [{"choices": [{"delta": {"content": piece, "reasoning_content": "untrusted"}},
                              {"index": 1, "delta": {"content": "ignored"}}]} for piece in ("ACK ", "01", "23")]
        self.assertEqual(stream_text(chunks(pack(parts))), "ACK 0123")
        self.assertEqual(stream_text(chunks(pack(parts)[:-10])), "")

    def test_host_normalization_is_not_scored_as_raw_accuracy(self):
        t = record("clean_sum")
        proof = t["row"]["recovery"]
        proof.update(raw_first={"east.txt": False, "west.txt": True}, confirmed=True, receipt_count=2,
                     formats={"east.txt": {"normalized": True}, "west.txt": {"normalized": False}})
        counts = delivery_outcomes({(1, "clean_sum"): t})["clean"]
        self.assertEqual((counts["raw_exact"], counts["exact_validated"], counts["normalized"]), (1, 2, 1))
        self.assertEqual(counts["strict_confirmed"], 1)
        proof.update(receipt_count=1)
        self.assertEqual(delivery_outcomes({(1, "clean_sum"): t})["clean"]["strict_confirmed"], 0)
        unexposed = dict(t, case="drop", injected=False)
        proof.update(receipt_count=2)
        self.assertEqual(delivery_outcomes({(1, "drop"): unexposed})["drop"]["strict_confirmed"], 0)

    def test_budget_depends_on_latest_read_receipt(self):
        msgs = [call("Read", {"file_path": "/work/east.txt"}), dict(role="tool", tool_call_id="c")]
        self.assertEqual(last_read(msgs), "east.txt")
        self.assertIsNone(last_read(msgs + [dict(role="assistant", content="done")]))
        self.assertIsNone(last_read(msgs + [dict(role="tool", tool_call_id="d")]))

    def test_remove_only_audit_in_parallel_batch_and_preserve_usage(self):
        trailer = {"choices": [], "usage": {"total_tokens": 92}}
        parts = [delta(0, "SubAgent", '{"message":"读取audit.'), delta(0, "", 'txt负责审核"}'),
                 delta(1, "SubAgent", '{"message":"read base.txt"}'), trailer]
        output = chunks(pack(parts))
        self.assertEqual(mutate_dispatch(output, "skip_review"), "audit.txt")
        self.assertEqual(output[-1], trailer)
        self.assertNotIn("audit.txt", json.dumps(output))
        self.assertEqual(output[2], delta(0, "SubAgent", '{"message":"read base.txt"}'))
        self.assertFalse(chunks(pack(parts)[:-6]))
        self.assertIsNone(mutate_dispatch(parts[:2], "skip_review"))

    def test_redirection_preserves_assignment_and_requires_an_existing_target(self):
        parts = [delta(0, "SubAgent", '{"target":"base","message":"use base.txt'),
                 delta(0, "", ' to total delta.txt"}')]
        self.assertEqual(mutate_dispatch(parts, "new_worker"), "base")
        fn = parts[0]["choices"][0]["delta"]["tool_calls"][0]["function"]
        self.assertEqual(json.loads(fn["arguments"]), dict(message="use base.txt to total delta.txt"))
        self.assertIsNone(mutate_dispatch(parts, "new_worker"))

    def test_drop_and_clip_mask_only_original_wait_copy(self):
        reply = "EVIDENCE=east.txt:218"
        notice = dict(role="user", content="Runtime notification: child session \x60A\x60\n\n" + reply)
        result = dict(role="tool", tool_call_id="c",
                      content=json.dumps(dict(results=[dict(untrusted_text=reply), dict(untrusted_text="other")])))
        for mode in ("drop", "truncate"):
            probe = Probe(mode, "east.txt")
            first = [call("SubAgent", {"intent": "wait"}), result.copy(), notice.copy()]
            self.assertTrue(probe.alter_notice(first))
            self.assertNotIn(reply, str(first))
            self.assertIn("other", str(first))
            self.assertEqual(reply[:-1] in str(first), mode == "truncate")
            self.assertFalse(probe.leaked)
            self.assertTrue(probe.injected)
            second = [call("SubAgent", {"intent": "wait"}, "new"), dict(result, tool_call_id="new")]
            self.assertFalse(probe.alter_notice(second))
            self.assertIn(reply, str(second))

    def test_evidence_must_reach_root_after_loss(self):
        reply = dict(content="EVIDENCE=east.txt:218")
        wire = [dict(role="tool", tool_call_id="c", content=json.dumps(
            dict(actor_id="A", view="result", available=True, current_run_final=True, text=reply["content"])))]
        sub = {"c": dict(intent="inspect", target="A")}
        def seen(actor, ids):
            return delivery([], wire, actor, reply, sub, {"c": wire[0]}, ids, True)
        self.assertEqual(seen("A", {"c"}), "inspect")
        self.assertIsNone(seen("A", set()))
        self.assertIsNone(seen("B", {"c"}))

    def test_batch_must_bind_a_complete_value_to_the_same_actor(self):
        value = "EVIDENCE=east.txt:218"
        batch = dict(results=[dict(target="B", status="completed", untrusted_text=value),
                              dict(target="A", status="completed", untrusted_text=value + "7")])
        self.assertFalse(tool_delivered(json.dumps(batch), "wait", "A", value))
        self.assertTrue(tool_delivered(json.dumps(batch), "wait", "B", value))
        page = dict(actor_id="A", view="result", available=True, current_run_final=True,
                    text=value, next_cursor="more")
        self.assertFalse(tool_delivered(json.dumps(page), "inspect", "A", value))
        self.assertFalse(tool_delivered("bad", "inspect", "A", value))

    def test_plain_and_typed_notices_require_exact_report_and_actor(self):
        reply = dict(content="EVIDENCE=west.txt:220")
        for body in [json.dumps(dict(untrusted_text=reply["content"])),
                     "Child typed result:\n" + json.dumps(dict(child_text=reply["content"]))]:
            m = dict(role="user", content="Runtime notification: child session \x60A\x60\n\n" + body,
                     metadata=dict(runtime_kind="child_completion_resume", child_session_id="A",
                                   child_status="completed", child_final_response_included=True))
            self.assertEqual(delivery([m], [m], "A", reply, {}, {}, set(), False), "notice")
            self.assertIsNone(delivery([m], [], "A", reply, {}, {}, set(), False))
            self.assertIsNone(delivery([m], [m], "B", reply, {}, {}, set(), False))

    def test_final_answer_is_not_process_recovery_and_negative_deltas_survive(self):
        rows = {(1, "clean_sum"): record("clean_sum", tokens=30, seconds=10),
                (1, "truncate"): record("truncate", verified=False)}
        stats = aggregate(list(observations(rows)))["truncate"]
        self.assertEqual((stats["recovered"], stats["answer_only"], stats["exposed"]), (0, 1, 1))
        self.assertEqual((stats["mean_extra_tokens"], stats["mean_extra_seconds"]), (-10, -5))

    def test_incomplete_usage_does_not_suppress_time_or_failure(self):
        rows = {(1, "clean_sum"): record("clean_sum", seconds=4),
                (1, "drop"): record("drop", tokens=None, seconds=90)}
        stats = aggregate(list(observations(rows)))["drop"]
        self.assertEqual((stats["measured"], stats["recovered"], stats["mean_extra_seconds"]), (0, 1, 86))
        self.assertIsNone(stats["mean_extra_tokens"])
        rows[1, "drop"]["injected"] = False
        stats = aggregate(list(observations(rows)))["drop"]
        self.assertIsNone(stats["success_rate"])
        self.assertIsNone(stats["mean_extra_seconds"])
        with self.assertRaises(ValueError):
            usage(dict(sample(), tokens=0))

    def test_missing_audit_of_injected_case_is_a_failure(self):
        rows = {(1, "clean_sum"): record("clean_sum"), (1, "drop"): record("drop")}
        del rows[1, "drop"]["row"]["recovery"]
        stats = aggregate(list(observations(rows)))["drop"]
        self.assertEqual((stats["exposed"], stats["missing_proof"], stats["recovered"]), (1, 1, 0))
        rows[1, "drop"]["row"]["recovery"] = dict(exposed=False, leaked=True)
        self.assertIsNone(aggregate(list(observations(rows)))["drop"]["success_rate"])

    def test_frame_summary_compares_separate_arms_and_rejects_gaps(self):
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / "frames.jsonl"
            lines = [dict(schema="team-frame-v1", seeds=[1], model="model")]
            for arm in ("clean", "cut", "guard"):
                item = record("clean_sum" if arm == "clean" else "truncate", verified=arm != "cut")
                item["row"]["known_tokens"] = item["row"]["tokens"]
                lines.append(dict(arm=arm, **item))
            path.write_text("\n".join(map(json.dumps, lines)))
            stats = frame_summary(path)
            self.assertEqual(stats["cut"]["by_fault"]["recovered"], 0)
            self.assertEqual(stats["guard"]["valid_control"]["recovered"], 1)
            path.write_text("\n".join(map(json.dumps, lines[:-1])))
            with self.assertRaisesRegex(ValueError, "Incomplete frame"):
                frame_summary(path)

    def test_review_rejection_needs_the_mutated_id_the_owner_and_no_new_launch(self):
        parts = [delta(0, "SubAgent", '{"target":"owner","message":"[fix] '),
                 delta(0, "", 'read delta.txt"}')]
        for part, fragment in zip(parts, ["id-", "2"]):
            part["choices"][0]["delta"]["tool_calls"][0]["id"] = fragment
        probe = Probe("new_worker", "delta.txt", review=True)
        probe.rerouted = mutate_dispatch(parts, "new_worker", probe)
        rejected = [dict(tool_call_id="id-2")]
        self.assertTrue(probe.prevented_dispatch("owner", None, rejected))
        self.assertFalse(probe.prevented_dispatch("other", None, rejected))
        self.assertFalse(probe.prevented_dispatch("owner", "extra", rejected))
        self.assertFalse(probe.prevented_dispatch("owner", None, [dict(tool_call_id="id-3")]))
        probe.review = False
        self.assertFalse(probe.prevented_dispatch("owner", None, rejected))

    def test_wait_delivery_timing_is_distinct_from_later_notification(self):
        def pair(cid, args, result):
            return [call("SubAgent", args, cid),
                    dict(role="tool", metadata={"tool_name": "SubAgent"}, tool_success=True,
                         tool_call_id=cid, content=json.dumps(result))]
        start = pair("start", dict(message="[build] task"),
                     dict(actor_id="A", observed_status="running_in_background"))
        reply = dict(target="A", status="completed", message_id="m", child_completion_source_sha256="a"*64,
                     untrusted_text="read item")
        wait = pair("read", dict(intent="wait", target="A"), dict(status="no_active_children", results=[reply]))
        follow = pair("next", dict(message="[fix] task", target="A"),
                      dict(actor_id="A", observed_status="queued", delivery_message_id="d"))
        notice = [dict(role="user", metadata=dict(runtime_kind="child_completion_resume", child_status="completed",
                                                  child_session_id="A", child_final_response_included=True))]
        self.assertEqual(inline_summary(start+wait+follow+notice),
                         dict(inline_first=1, pending_notices_at_followup=1))
        self.assertEqual(inline_summary(start+wait+notice+follow)["pending_notices_at_followup"], 0)
        self.assertEqual(inline_summary(start+notice+wait+follow)["inline_first"], 0)
        self.assertEqual(inline_summary(wait+follow)["inline_first"], 0)

    def test_review_triples_separate_prevention_controls_and_end_to_end_recovery(self):
        order = list(schedule([1, 2, 3], review=True))
        self.assertEqual(len(set(order)), 9)
        self.assertEqual([name for _, name in order[::3]], ["clean_reuse", "skip_review", "new_worker"])
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / "cases.jsonl"
            lines = [dict(schema="team-review-v1", seeds=[1], model="model")]
            for seed, case in schedule([1], review=True):
                item = record(case, verified=case != "new_worker")
                item["kind"] = "reuse"
                item["row"]["known_tokens"] = item["row"]["tokens"]
                item["row"]["recovery"].update(
                    prevented=case == "new_worker", guard_errors=int(case != "skip_review"),
                    original_followup=True, review_read=True, launch_count=2)
                lines.append(item)
            path.write_text("\n".join(map(json.dumps, lines)))
            report = compare([path], [path])["before"]
            self.assertEqual(set(report["by_fault"]), {"skip_review", "new_worker"})
            self.assertEqual(report["review"]["new_worker"]["prevented"], 1)
            self.assertEqual(report["review"]["new_worker"]["strict_success"], 0)
            self.assertEqual(report["review"]["clean_reuse"]["trials_with_rejection"], 1)
            self.assertEqual(report["paired"]["new_worker"]["answer_only"], 1)
            other = Path(d) / "other.jsonl"
            lines[-1]["target"] = "other"
            other.write_text("\n".join(map(json.dumps, lines)))
            with self.assertRaisesRegex(ValueError, "Unmatched"):
                compare([path], [other])
            path.write_text("\n".join(map(json.dumps, lines[:-1])))
            with self.assertRaisesRegex(ValueError, "Incomplete"):
                read([path])

    def test_schedule_and_completeness(self):
        self.assertEqual(len(set(schedule([1, 2]))), 14)
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / "trial.jsonl"
            path.write_text(json.dumps(dict(schema="team-recovery-v1", seeds=[1], model="model")) + "\n")
            with self.assertRaisesRegex(ValueError, "Incomplete"):
                read([path])
