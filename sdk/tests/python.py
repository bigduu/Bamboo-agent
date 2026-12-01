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
chat = client.chat({"message": marker}, idempotency_key=key)
session_id = chat["session_id"]
assert client.chat({"message": marker}, idempotency_key=key)["session_id"] == session_id
assert client.get_session(session_id)["session"]["id"] == session_id
expect_status(lambda: client.history(str(uuid4())), 404)

for turn in range(2):
    if turn:
        client.chat({"session_id": session_id, "message": marker + " follow-up"})
    with client.events(session_id) as events:
        key = str(uuid4())
        run = client.execute(session_id, idempotency_key=key)
        if not turn:
            assert run.get("run_id"), run
        assert run["status"] in ("started", "already_running", "completed"), run
        assert client.execute(session_id, idempotency_key=key) == run
        received = list(events)
    assert "".join(event["content"] for event in received if event["type"] == "token") == "Bamboo SDK 你好"
    assert any(event["type"] == "complete" for event in received)
    wait_for_settled_run(client, session_id, "completed")

history = client.history(session_id)
assert [message["content"] for message in history["messages"] if message["role"] == "user"] == [
    marker, marker + " follow-up"
]
assert [message["content"] for message in history["messages"] if message["role"] == "assistant"] == [
    "Bamboo SDK 你好", "Bamboo SDK 你好"
]

client.chat({"session_id": session_id, "message": "Bamboo SDK hold"})
with client.events(session_id) as events:
    client.execute(session_id)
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
