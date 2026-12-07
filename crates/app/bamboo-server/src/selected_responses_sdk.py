"""Exercise Bamboo's selected-run Responses route with the official client."""

import importlib.metadata
import json
import sys

from openai import APIStatusError, DefaultHttpxClient, OpenAI


def exercise(base_url, cases):
    with DefaultHttpxClient(trust_env=False) as http, OpenAI(
        base_url=f"{base_url}/openai/v1",
        api_key="synthetic-local-only",
        max_retries=0,
        timeout=35,
        http_client=http,
        _strict_response_validation=True,
    ) as client:
        for name, case in cases.items():
            succeeds = name not in ("cancelled", "failed")
            args = {
                "model": "bamboo-agent",
                "input": [],
                "extra_headers": case["headers"],
            }
            events = []
            response_id = None
            prefix = f"Visible α for {case['prompt']}"
            with client.responses.stream(**args) as stream:
                for event in stream:
                    assert event.sequence_number == len(events)
                    events.append(event.type)
                    if event.type == "response.created":
                        response_id = event.response.id
                        assert event.response.status == "in_progress"
                        assert event.response.usage is None
                    if event.type == "response.output_text.delta" and event.delta == prefix:
                        if name == "cancelled":
                            run = response_id.removeprefix("resp_")
                            control = http.post(
                                f"{base_url}/api/v1/sessions/{case['id']}/stop",
                                headers={"Bamboo-Run-Id": run},
                                json={},
                            )
                        else:
                            control = http.post(f"{base_url}/__test/provider/release")
                        control.raise_for_status()
                    if event.type == "error":
                        assert name == "cancelled"
                        assert event.code == "selected_run_cancelled"
                    if event.type == "response.failed":
                        assert name == "failed"
                        assert event.response.id == response_id
                        assert event.response.status == "failed"
                        assert event.response.error.code == "server_error"
                        assert event.response.output_text == prefix
                if succeeds:
                    final = stream.get_final_response()
                    assert final.id == response_id
                    assert final.status == "completed"
                    assert events[-1] == "response.completed"
                    assert final.output_text == f"{prefix} and finished β"
                    if name == "measured":
                        assert final.usage.total_tokens == 22
                        assert final.usage.input_tokens_details.cached_tokens == 4
                        assert final.usage.input_tokens_details.cache_write_tokens == 0
                        assert final.usage.output_tokens_details.reasoning_tokens == 1
                    else:
                        assert final.usage is None
                    if name in ("totals", "partial_details"):
                        expected = {
                            "bamboo_input_tokens": "17",
                            "bamboo_output_tokens": "5",
                            "bamboo_total_tokens": "22",
                        }
                        if name == "partial_details":
                            expected.update(
                                bamboo_cached_tokens="4", bamboo_reasoning_tokens="1"
                            )
                        assert final.metadata == expected
                    else:
                        assert final.metadata is None
            assert "response.output_text.delta" in events
            if succeeds:
                retried = client.responses.create(**args)
                assert retried.id == final.id
                assert retried.output_text == final.output_text
                assert retried.usage == final.usage
                assert retried.metadata == final.metadata
            else:
                assert "response.completed" not in events
                assert events[-1] == ("error" if name == "cancelled" else "response.failed")
                try:
                    client.responses.create(**args)
                except APIStatusError as error:
                    assert error.status_code == (409 if name == "cancelled" else 500)
                    code = "selected_run_cancelled" if name == "cancelled" else "selected_run_failed"
                    assert error.code == code
                else:
                    raise AssertionError(f"{name} retry unexpectedly succeeded")


fixture = json.load(sys.stdin)
exercise(fixture["base_url"], fixture["cases"])
print(f"openai {importlib.metadata.version('openai')}: strict Responses SDK over loopback HTTP passed")
