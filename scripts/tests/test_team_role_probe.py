"""Offline routing and perturbation checks for the real model harness."""
import json
import sys
import unittest
from unittest.mock import patch
from tempfile import TemporaryDirectory
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from team_context_probe import tool_fragments
from team_recovery_probe import member_request
from team_role_probe import assign, exposed
from team_handoff_check import rejected_reports


class RoleProbeTest(unittest.TestCase):
    def test_wrong_member_or_unrelated_failure_is_not_a_report_rejection(self):
        invalid = "team_report: invalid or incomplete compact Read report"
        event = dict(type="sub_agent_completed", status="error", child_session_id="child", error=invalid)
        meta = dict(child_session_id="child", runtime_kind="child_completion_resume", child_status="error",
                    child_completion_source="stamp", child_error=invalid)
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root/"children"/"child").mkdir(parents=True)
            messages = [dict(role="user", metadata=meta)]
            with (patch("team_handoff_check.transcript", return_value=messages),
                  patch("team_handoff_check.evidence", return_value=({"east.txt":True}, {}, True))):
                def rejected():
                    return rejected_reports(root, [event], root, {"east.txt":1})["rejected"]

                self.assertEqual(rejected(), ["east.txt"])
                meta.pop("child_error")
                self.assertEqual(rejected(), [])
                meta.update(child_typed_result_included=True, child_report_rejected=True,
                            child_completion_source_sha256="a"*64)
                self.assertEqual(rejected(), ["east.txt"])
                event["child_session_id"] = "other"
                self.assertEqual(rejected(), [])
                event.update(child_session_id="child", error="unavailable")
                self.assertEqual(rejected(), [])

    def test_report_only_requires_correlated_read_and_live_hint(self):
        hint = "Reply only in one plain line. No spaces or placeholders."
        read = dict(id="read", function=dict(name="Read", arguments='{"file_path":"base.txt"}'))
        messages = [dict(role="assistant", tool_calls=[read]),
                    dict(role="tool", tool_call_id="read", content=hint)]
        request = dict(messages=messages, stream=True)
        self.assertFalse(member_request(request))
        messages.append(dict(role="user", content=hint))
        self.assertTrue(member_request(request))
        self.assertFalse(member_request(dict(request, stream=False)))
        messages[1]["tool_call_id"] = "other"
        self.assertFalse(member_request(request))
        self.assertTrue(member_request(dict(request, tools=[read])))

    def test_role_only_on_existing_split_dispatch(self):
        def chat(i, name, **args):
            payload = json.dumps(args)
            return [dict(index=i, function=dict(name=name, arguments=payload[:9])),
                    dict(index=i, function=dict(arguments=payload[9:]))]

        message = "[owner] base.txt extract values"
        calls = (chat(0, "SubAgent", message=message) +
                 chat(1, "SubAgent", target="owner", message=message) +
                 chat(2, "SubAgent", message="[review] audit.txt") +
                 chat(3, "Read", message=message) +
                 chat(4, "SubAgent", message=message, model="special"))
        parts = [dict(choices=[dict(delta=dict(tool_calls=[c]))]) for c in calls]
        parts.append(dict(usage={"total_tokens": 99}))
        original = [(n, a) for n, a, _ in tool_fragments(parts)]
        self.assertEqual(assign(parts, "labels"), ["base.txt", "audit.txt"])
        current = [(n, a) for n, a, _ in tool_fragments(parts)]
        self.assertEqual(current[0][1], dict(message=message, role="analyst"))
        self.assertEqual(current[2][1]["role"], "auditor")
        self.assertEqual(parts[-1]["usage"]["total_tokens"], 99)
        assign(parts, "default")
        self.assertEqual(original, [(n, a) for n, a, _ in tool_fragments(parts)])

    def test_exposure_needs_real_assignment_receipts(self):
        assignments = [dict(file="base.txt", role="analyst", followup=False),
                       dict(file="audit.txt", role="auditor", followup=False)]
        event = dict(delivered=True, applied=["base.txt", "audit.txt"])
        trial = dict(row=dict(recovery=dict(assignments=assignments)), role_events=[event])
        self.assertTrue(exposed(trial, "labels"))
        self.assertFalse(exposed(trial, "inspection"))
        event["delivered"] = False
        self.assertFalse(exposed(trial, "labels"))
        event["delivered"] = True
        assignments.pop()
        self.assertFalse(exposed(trial, "labels"))
