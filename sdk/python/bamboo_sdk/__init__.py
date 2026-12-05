"""Client for the Bamboo Agent HTTP API."""

import json
import re
from collections.abc import Generator, Iterator, Mapping
from contextlib import contextmanager
from http.client import HTTPResponse
from typing import Any, Literal, NotRequired, TypedDict, cast
from urllib.error import HTTPError
from urllib.parse import quote, urlsplit, urlunsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener

__all__ = ["AgentEvent", "BambooApiError", "BambooClient", "ChatResult", "ChatStatus", "Execution"]


ChatStatus = Literal["started", "already_running", "queued", "completed", "accepted", "local_started", "start_failed"]


class ChatResult(TypedDict):
    session_id: str
    status: ChatStatus
    stream_url: str
    message_id: NotRequired[str]
    ingress_seq: NotRequired[int]
    run_id: NotRequired[str]
    sync: NotRequired[dict[str, Any]]
    start_error: NotRequired[dict[str, Any]]


class Execution(TypedDict):
    session_id: str
    status: str
    events_url: str
    run_id: NotRequired[str]


class AgentEvent(TypedDict):
    type: str
    content: NotRequired[str]
    run_id: NotRequired[str]


class BambooApiError(Exception):
    def __init__(self, status: int, body: str) -> None:
        super().__init__(f"Bamboo API returned HTTP {status}")
        self.status = status
        self.body = body


class _NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def _valid_session_id(session_id: str) -> str:
    if not session_id or session_id in (".", ".."):
        raise ValueError("Invalid Bamboo session ID")
    return session_id


def _session_path(session_id: str) -> str:
    return "/sessions/" + quote(_valid_session_id(session_id), safe="")


def _json_object(value: Any) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise ValueError("Expected a Bamboo JSON object")
    return value


def _read_events(response: HTTPResponse) -> Iterator[AgentEvent]:
    data: list[str] = []
    for raw_line in response:
        line = raw_line.decode("utf-8").rstrip("\r\n")
        if not line:
            if not data:
                continue
            payload = "\n".join(data)
            data.clear()
            if payload == "[DONE]":
                return
            if payload == "[KEEPALIVE]":
                continue
            event = _json_object(json.loads(payload))
            if not isinstance(event.get("type"), str) or not event["type"]:
                raise ValueError("Bamboo event is missing its type")
            yield cast(AgentEvent, event)
        elif line == "data" or line.startswith("data:"):
            data.append(line[5:].removeprefix(" "))
    raise EOFError("Bamboo event stream ended before [DONE]")


class BambooClient:
    def __init__(
        self,
        base_url: str = "http://127.0.0.1:9562",
        *,
        token: str | None = None,
        device_id: str | None = None,
        timeout: float = 30,
    ) -> None:
        url = urlsplit(base_url)
        if (
            url.scheme not in ("http", "https")
            or not url.hostname
            or url.username is not None
            or "?" in base_url
            or "#" in base_url
        ):
            raise ValueError("Bamboo base URL must be HTTP(S) without credentials, query, or fragment")
        if bool(token) != bool(device_id):
            raise ValueError("Bamboo device authentication requires both token and device_id")
        path = url.path.rstrip("/")
        if not path.endswith("/api/v1"):
            path += "/api/v1"
        self._base_url = urlunsplit((url.scheme, url.netloc, path, "", ""))
        self._auth = (
            {"Authorization": f"Bearer {token}", "X-Device-Id": device_id}
            if token and device_id
            else {}
        )
        self._timeout = timeout
        self._opener = build_opener(_NoRedirect())

    def bootstrap(self) -> dict[str, Any]:
        return self._json("/bootstrap")

    def chat(self, request: Mapping[str, Any], *, idempotency_key: str | None = None) -> ChatResult:
        return cast(ChatResult, self._post("/chat", request, idempotency_key))

    def resume(
        self,
        session_id: str,
        execution: Mapping[str, Any] | None = None,
        *,
        idempotency_key: str | None = None,
    ) -> Execution:
        return cast(
            Execution,
            self._post(
                "/chat",
                {"action": "resume", "session_id": _valid_session_id(session_id), "execution": execution or {}},
                idempotency_key,
            ),
        )

    def get_session(self, session_id: str) -> dict[str, Any]:
        return self._json(_session_path(session_id))

    def active_runs(self) -> dict[str, Any]:
        return self._json("/runs/active")

    def history(self, session_id: str) -> dict[str, Any]:
        return self._json(_session_path(session_id) + "/history")

    def reply_to(self, session_id: str, input_id: str) -> str | None:
        """Read the visible reply after an admitted input, or None while pending."""
        if not input_id:
            raise ValueError("A Bamboo input ID is required")
        result = self._json(_session_path(session_id) + "/history?require_cursor=true&since_message_id=" + quote(input_id, safe=""))
        if result.get("session_id") != session_id or result.get("is_delta") is not True or result.get("truncated"):
            return None
        for message in result["messages"]:
            if message.get("role") == "user":
                break
            if (message.get("role") == "assistant" and message.get("phase") != "commentary"
                    and message.get("content", "").strip() and not message.get("tool_calls")):
                return message["content"]
        return None

    @contextmanager
    def events(self, session_id: str) -> Generator[Iterator[AgentEvent], None, None]:
        """Stream events for a submitted turn and close the subscription on exit."""
        with self._request(_session_path(session_id) + "/events", "text/event-stream") as response:
            yield _read_events(response)

    def stop(self, session_id: str, run_id: str) -> dict[str, Any]:
        path = _session_path(session_id) + "/stop"
        if not re.fullmatch(r"[!-~]{1,128}", run_id):
            raise ValueError("Invalid Bamboo run ID")
        bootstrap = self.bootstrap()
        server = bootstrap.get("server")
        capabilities = bootstrap.get("capabilities")
        if (
            not isinstance(server, dict)
            or server.get("product") != "bamboo"
            or not isinstance(capabilities, list)
            or "http.single_chat_turn.v1" not in capabilities
        ):
            raise ValueError("Bamboo server does not advertise exact run cancellation")
        stopped = self._json(path, method="POST", headers={"Bamboo-Run-Id": run_id})
        if (
            stopped.get("success") is not True
            or stopped.get("session_id") != session_id
            or stopped.get("run_id") != run_id
        ):
            raise ValueError("Bamboo did not confirm cancellation of the selected run")
        return stopped

    def _post(
        self, path: str, request: Mapping[str, Any], idempotency_key: str | None
    ) -> dict[str, Any]:
        headers = {"Content-Type": "application/json"}
        if idempotency_key is not None:
            headers["Idempotency-Key"] = idempotency_key
        body = json.dumps(dict(request), allow_nan=False).encode("utf-8")
        return self._json(path, method="POST", headers=headers, body=body)

    def _json(
        self,
        path: str,
        *,
        method: str = "GET",
        headers: dict[str, str] | None = None,
        body: bytes | None = None,
    ) -> dict[str, Any]:
        with self._request(path, "application/json", method=method, headers=headers, body=body) as response:
            return _json_object(json.load(response))

    def _request(
        self,
        path: str,
        accept: str,
        *,
        method: str = "GET",
        headers: dict[str, str] | None = None,
        body: bytes | None = None,
    ) -> HTTPResponse:
        request = Request(
            self._base_url + path,
            data=body,
            headers={**(headers or {}), **self._auth, "Accept": accept},
            method=method,
        )
        try:
            response = self._opener.open(request, timeout=self._timeout)
        except HTTPError as error:
            with error:
                raise BambooApiError(error.code, error.read().decode("utf-8", "replace")) from None
        if response.headers.get("Content-Type", "").split(";", 1)[0].strip().lower() != accept:
            response.close()
            raise ValueError(f"Expected Bamboo content type {accept}")
        return cast(HTTPResponse, response)
