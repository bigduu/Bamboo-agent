"""Verify typed completion receipts independently of the benchmark answer key."""
import copy
import json
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from team_evidence import _RESULT_GUARD, digest, handoff, verified_delivery


class TypedHandoff(unittest.TestCase):
    def setUp(self):
        self.child = dict(id="member", created_at="birth")
        self.reply = dict(id="answer", content="DATA=记录:7")
        self.source = dict(activation_run_id="run", child_session_id="member", child_created_at="birth",
                           parent_session_id="parent", assignment_sha256="a"*64, project_id=None,
                           runtime_run_id="runtime", input_sha256="b"*64, status="completed", error_sha256=None,
                           last_assistant=dict(message_id="answer", message_sha256="c"*64),
                           result_message_id="answer")
        self.data = dict(view="typed_result", available=True, child_status="completed",
                         child_text=self.reply["content"], result_sha256=digest(self.reply["content"]).hex())
        observation = dict(kind="committed_terminal_source", source_contents_match=True,
                           child_session_id="member", child_created_at="birth", parent_session_id="parent",
                           assignment_sha256="a"*64, terminal_source=self.source)
        source_hash = digest(json.dumps(self.source, separators=(",", ":"))).hex()
        self.meta = dict(runtime_kind="child_completion_resume", child_typed_result_included=True,
                         child_completion_source_sha256=source_hash, child_result_observation=observation,
                         child_status="completed", child_session_id="member", child_final_response_included=True)

    def notice(self, content):
        envelope = dict(id="event", target_session_id="parent", kind="child_outcome",
                        source=dict(type="runtime", subsystem="child_completion_coordinator"),
                        body=dict(type="child_outcome", child_session_id="member", status="completed",
                                  provider_message=dict(content=dict(text=content))))
        return dict(id="event", role="user", content=content,
                    metadata=dict(self.meta, session_message=envelope))

    def observe(self, wire=True):
        content = ("Runtime notification: child session `member`\n\nChild typed result:\n"
                   + json.dumps(self.data))
        messages = [self.notice(content), dict(role="assistant", content="final")]
        return handoff("parent", self.child, self.reply, messages, {digest(content)} if wire else set())

    HEADER = ("Runtime notification: child session `member` finished with status `completed`. "
              "Remaining child sessions: 0.")

    def check(self, body, *, admitted=True, header=None, change=None):
        notice = self.notice((header or self.HEADER + _RESULT_GUARD) + "\n\n" + body)
        if not self.meta.get("child_typed_result_included"):
            notice["metadata"]["session_message"]["body"]["result"] = self.reply["content"]
        if change:
            change(notice)
        return verified_delivery("parent", self.child, self.reply, notice, admitted=admitted)

    def test_full_and_compact_explorer_observations(self):
        def check():
            return self.check("Child typed result:\n" + json.dumps(self.data) + "\n\nEND_RESULT\n\nGuide")

        self.assertTrue(check())
        self.data["host_observation"] = self.meta.pop("child_result_observation")
        self.assertTrue(check())
        self.meta["child_result_observation"] = {}
        self.assertFalse(check())
        del self.meta["child_result_observation"]
        self.data["host_observation"]["source_contents_match"] = False
        self.assertFalse(check())

    def worker(self):
        for field in ("child_typed_result_included", "child_completion_source_sha256", "child_result_observation"):
            del self.meta[field]
        self.meta["child_completion_source"] = self.source
        return json.dumps(dict(host_observation=dict(read_succeeded=True),
                               untrusted_text=self.reply["content"])) + "\n\nEND_RESULT\n\nGuide"

    def test_worker_read_and_unframed_result(self):
        self.reply["content"] += "\n\nEND_RESULT\n\nChild typed result:\n{}"
        self.assertTrue(self.check(self.worker()))
        plain = ("Child final response:\n" + self.reply["content"]
                 + "\n\nResume the parent task using this child result and continue from the previous plan.")
        self.assertTrue(self.check(plain, header=self.HEADER))
        self.assertFalse(self.check(plain.replace("记录", "wrong"), header=self.HEADER))

    def test_partial_or_ambiguous_frames_never_count(self):
        valid = self.worker()
        for body in [valid.split("END_RESULT")[0], valid.replace("true", "false"),
                     valid.replace("END_RESULT", "END_RESULTS"),
                     '{"untrusted_text":"wrong",' + valid[1:], valid.replace("DATA=", "DIFFERENT=")]:
            self.assertFalse(self.check(body))
        self.assertFalse(self.check(valid, header=self.HEADER))
        self.assertFalse(self.check(valid, header=self.HEADER.replace("member", "another") + _RESULT_GUARD))

    def test_clipped_typed_frame(self):
        self.assertFalse(self.check("Child typed result:\n" + json.dumps(self.data)))

    def test_admission_lifetime_and_terminal_identity_required(self):
        valid = self.worker()
        for admitted in (False, None, 1):
            self.assertFalse(self.check(valid, admitted=admitted))
        for field, value in [("child_output_truncated", True), ("child_error", "failed"),
                             ("child_final_response_included", False)]:
            self.assertFalse(self.check(valid, change=lambda m: m["metadata"].update({field: value})))
        for field in ("child_created_at", "child_session_id", "parent_session_id", "result_message_id"):
            old = self.source[field]
            self.source[field] = "stale"
            self.assertFalse(self.check(valid))
            self.source[field] = old
        self.assertFalse(self.check(valid, change=lambda m: m["metadata"]["session_message"]["body"].update(
            result="mismatch")))
        self.assertFalse(self.check(valid, change=lambda m: m.update(metadata=None)))
        self.source["last_assistant"]["message_id"] = "stale"
        self.assertFalse(self.check(valid))

    def test_typed_source_and_answer_require_an_observed_delivery(self):
        self.meta = json.loads(json.dumps(self.meta, sort_keys=True))
        seen = self.observe()
        self.assertEqual(seen["projection"], "full")
        self.assertTrue(seen["in_root_request"] and seen["before_first_answer"])
        self.assertFalse(self.observe(wire=False)["in_root_request"])

    def test_typed_mismatches_cannot_confirm_a_handoff(self):
        for obj, field, wrong in [
            (self.data, "available", False), (self.data, "child_text", "wrong"),
            (self.data, "truncated", True), (self.data, "result_sha256", "d"*64),
            (self.meta, "child_completion_source_sha256", "d"*64),
            (self.source, "activation_run_id", "other"), (self.child, "created_at", "stale"),
            (self.meta["child_result_observation"], "source_contents_match", False),
            (self.reply, "id", "different"), (self.meta, "child_completion_source", copy.deepcopy(self.source))
        ]:
            with self.subTest(field=field):
                old = obj.get(field)
                obj[field] = wrong
                self.assertEqual(self.observe()["projection"], "unknown")
                if old is None:
                    obj.pop(field)
                else:
                    obj[field] = old


if __name__ == "__main__":
    unittest.main()
