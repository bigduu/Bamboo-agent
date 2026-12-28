"""Verify typed completion receipts independently of the benchmark answer key."""
import copy
import json
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from team_evidence import digest, handoff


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

    def observe(self, wire=True):
        content = ("Runtime notification: child session `member`\n\nChild typed result:\n"
                   + json.dumps(self.data))
        envelope = dict(id="event", target_session_id="parent", kind="child_outcome",
                        source=dict(type="runtime", subsystem="child_completion_coordinator"),
                        body=dict(type="child_outcome", child_session_id="member", status="completed",
                                  provider_message=dict(content=dict(text=content))))
        messages = [dict(id="event", role="user", content=content,
                         metadata=dict(self.meta, session_message=envelope)),
                    dict(role="assistant", content="final")]
        return handoff("parent", self.child, self.reply, messages, {digest(content)} if wire else set())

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
