import os
import sys
from time import sleep
from uuid import uuid4

from bamboo_sdk import BambooApiError, BambooClient


def expect_status(operation, status):
    try:
        operation()
    except BambooApiError as error:
        assert error.status == status, error.body
    else:
        raise AssertionError(f"Expected HTTP {status}")


def wait_for_settled_run(client, session_id, status):
    for _ in range(100):
        session = client.get_session(session_id)["session"]
        if not session["is_running"] and session.get("last_run_status") == status:
            return
        sleep(0.025)
    raise AssertionError(f"Bamboo did not persist run status {status}")


client = BambooClient(sys.argv[1])
marker = f"Bamboo SDK Python {uuid4()}"
key = str(uuid4())
initial = {"message": marker, "execution": {"no_human_approver": False}}
chat = client.chat(initial, idempotency_key=key)
session_id = chat["session_id"]
assert chat.get("run_id") or (chat["status"] == "queued" and chat.get("message_id")), chat
assert client.chat(initial, idempotency_key=key) == chat
assert client.get_session(session_id)["session"]["id"] == session_id
expect_status(lambda: client.history(str(uuid4())), 404)

def wait_for_reply(input_id):
    for _ in range(60):
        reply = client.reply_to(session_id, input_id)
        if reply is not None:
            return reply
        sleep(0.1)
    raise AssertionError("The admitted input did not receive a reply")


for turn in range(2):
    run = client.chat({"session_id": session_id, "message": marker + " follow-up"}) if turn else chat
    if run["status"] == "queued":
        assert wait_for_reply(run["message_id"]) == "Bamboo SDK 你好"
        wait_for_settled_run(client, session_id, "completed")
        continue
    assert run["status"] in ("started", "already_running", "completed"), run
    if turn:
        wait_for_settled_run(client, session_id, "completed")
    with client.events(session_id) as events:
        received = list(events)
    if not turn:
        assert "".join(event["content"] for event in received if event["type"] == "token") == "Bamboo SDK 你好"
    assert any(event["type"] == "complete" for event in received)
    wait_for_settled_run(client, session_id, "completed")

assert wait_for_reply(chat["message_id"]) == "Bamboo SDK 你好"
assert client.reply_to(session_id, str(uuid4())) is None
assert client.resume(session_id)["status"] == "completed"
history = client.history(session_id)
assert [message["content"] for message in history["messages"] if message["role"] == "user"] == [
    marker, marker + " follow-up"
]
assert [message["content"] for message in history["messages"] if message["role"] == "assistant"] == [
    "Bamboo SDK 你好", "Bamboo SDK 你好"
]

client.chat({"session_id": session_id, "message": "Bamboo SDK hold"})
with client.events(session_id) as events:
    for _ in range(100):
        runs = client.active_runs()["sessions"]
        run_id = next((run["run_id"] for run in runs if run["session_id"] == session_id), None)
        if run_id:
            break
        sleep(0.025)
    else:
        raise AssertionError("Run must appear in the active snapshot")
    expect_status(lambda: client.stop(session_id, "stale-run"), 409)
    assert client.stop(session_id, run_id)["run_id"] == run_id
wait_for_settled_run(client, session_id, "cancelled")

if fixture_url := os.environ.get("BAMBOO_SDK_QUEUED_FIXTURE"):
    probe = BambooClient(fixture_url)
    queued = probe.chat({"message": "python"})
    assert queued["status"] == "queued" and not queued.get("run_id")
    for expected in [None, None, None, None, None, "queued answer"]:
        assert probe.reply_to(queued["session_id"], queued["message_id"]) == expected
