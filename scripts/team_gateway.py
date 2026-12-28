"""Per-trial loopback meter for OpenAI Chat Completions, including auxiliary calls."""

import hashlib
import http.client
import json
import secrets
import threading
import time
from contextlib import contextmanager
from dataclasses import dataclass, replace
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from types import SimpleNamespace
from typing import Optional
from urllib.parse import urlsplit

from team_evidence import digest, root_notices


@dataclass(frozen=True)
class Call:
    effort: Optional[str]
    status: Optional[int] = None
    models: tuple = ()
    counts: Optional[tuple] = None
    cached_tokens: Optional[int] = None


class OutputLimit:
    """Bind the provider terminal reason to one tool receipt and exact answer."""

    def __init__(self, message):
        self.answer = hashlib.sha256()
        self.reason = None
        messages = message.get("messages") or []
        self.receipt = next((
            m.get("tool_call_id") for m in reversed(messages)
            if isinstance(m, dict) and m.get("role") in ("tool", "assistant")
        ), None) if isinstance(messages, list) else None

    def observe(self, chunk):
        if not self.receipt or not isinstance(chunk, dict):
            return
        choices = chunk.get("choices")
        if not choices:
            return
        if not isinstance(choices, list) or len(choices) != 1 or not isinstance(choices[0], dict):
            self.receipt = None
            return
        choice = choices[0]
        delta = choice.get("delta") or choice.get("message") or {}
        if not isinstance(delta, dict) or delta.get("tool_calls"):
            self.receipt = None
            return
        if isinstance(delta.get("content"), str):
            self.answer.update(delta["content"].encode())
        if choice.get("finish_reason"):
            self.reason = choice["finish_reason"]

    def key(self):
        if self.reason == "length" and isinstance(self.receipt, str) and self.receipt:
            return digest(self.receipt), self.answer.digest()


def usage(line, routes, limit=None):
    # The final usage trailer is cumulative. Never sum intermediate chunks.
    try:
        chunk = json.loads(line.removeprefix(b"data:").strip())
    except (ValueError, UnicodeError):
        if limit:
            limit.receipt = None
        return None, None
    if limit:
        limit.observe(chunk)
    if isinstance(chunk, dict) and isinstance(chunk.get("model"), str):
        routes.add(chunk["model"])
    if not isinstance(chunk, dict) or not isinstance(chunk.get("usage"), dict):
        return None, None
    item = chunk["usage"]
    counts = [item.get(k) for k in ("prompt_tokens", "completion_tokens", "total_tokens")]
    if any(type(n) is not int or n < 0 for n in counts) or sum(counts[:2]) != counts[2]:
        return None, None
    details = item.get("prompt_tokens_details")
    cache = item.get("prompt_cache_hit_tokens")
    if isinstance(details, dict) and "cached_tokens" in details:
        value = details["cached_tokens"]
        if cache is None or (type(cache) is int and value == cache):
            cache = value
        else:
            cache = None
    if type(cache) is not int or not 0 <= cache <= counts[0]:
        cache = None
    return tuple(counts), cache


class Meter:
    def __init__(self, url, model, key, limit):
        parsed = urlsplit(url)
        local = parsed.scheme == "http" and parsed.hostname in ("127.0.0.1", "::1", "localhost")
        if (
            (not local and parsed.scheme != "https")
            or not parsed.hostname
            or parsed.username is not None
            or parsed.query
            or parsed.fragment
        ):
            raise ValueError("Use a clean HTTPS provider base URL or local loopback HTTP")
        self.endpoint, self.model, self.key = parsed, model, key
        self.limit = limit
        self.token = secrets.token_hex(24)
        self.lock = threading.Condition()
        self.pending = set()
        self.observations = []
        self.exhausted = False
        self.first_request_at = None
        self.root_prompt = None
        self.last_root_index = -1
        self.last_root_notices = None
        self.limited = set()

    @property
    def calls(self):
        return tuple(c.counts for c in self.observations)

    def snapshot(self, drain_seconds=0):
        with self.lock:
            # A one-shot CLI may exit while its last auxiliary request is in flight.
            # Never extend CLI wall time, retry, or invent a missing response.
            self.lock.wait_for(lambda: not self.pending, timeout=drain_seconds)
            return SimpleNamespace(
                limited=frozenset(self.limited),
                root_notices=(
                    self.last_root_notices if self.last_root_index >= 0
                    and self.observations[self.last_root_index].status == 200 else None
                ),
                model=self.model,
                calls=self.calls,
                observations=tuple(self.observations),
                routes=sorted({m for c in self.observations for m in c.models}),
                exhausted=self.exhausted,
            )

    def prepare_trial(self, exe, work, data, env):
        """Optional setup in the synthetic home, before the CLI clock starts."""

    def trial_metrics(self, start):
        return {}

    def reserve(self, message=None):
        notices = root_notices(message, self.root_prompt) if isinstance(message, dict) else None
        with self.lock:
            if len(self.observations) >= self.limit:
                self.exhausted = True
                return None
            if not self.observations:
                self.first_request_at = time.monotonic()
            if notices is not None:
                self.last_root_index = len(self.observations)
                self.last_root_notices = notices
            self.pending.add(len(self.observations))
            self.observations.append(Call(None))
            return len(self.observations) - 1

    def finish(self, index):
        with self.lock:
            self.pending.remove(index)
            self.lock.notify_all()

    def observe(self, index, **fields):
        with self.lock:
            self.observations[index] = replace(self.observations[index], **fields)

    @contextmanager
    def listen(self, *, port=0):
        # Rebind the same loopback port for a persisted provider. Each trial
        # still owns a different server, meter, pending set and request cap.
        with ThreadingHTTPServer(("127.0.0.1", port), getattr(self, "handler", Handler)) as server:
            server.meter = self
            thread = threading.Thread(target=server.serve_forever, args=(0.05,), daemon=True)
            thread.start()
            try:
                yield f"http://127.0.0.1:{server.server_port}/v1"
            finally:
                server.shutdown()
                thread.join()


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_GET(self):
        meter = self.server.meter
        if self.path != "/v1/models" or not self.authorized():
            return self.send_error(403)
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(json.dumps({"data": [{"id": meter.model}]}).encode())

    def authorized(self):
        return self.headers.get("Authorization") == "Bearer " + self.server.meter.token

    def publish(self, index, measurement, routes, limit=None):
        if limit and limit.key():
            with self.server.meter.lock:
                self.server.meter.limited.add(limit.key())
        counts, cached_tokens = measurement
        self.server.meter.observe(
            index, counts=counts, cached_tokens=cached_tokens, models=tuple(sorted(routes))
        )

    def request_body(self, size):
        return self.rfile.read(size)

    def do_POST(self):
        meter = self.server.meter
        if self.path != "/v1/chat/completions" or not self.authorized():
            return self.send_error(403)
        try:
            size = int(self.headers.get("Content-Length", "0"))
            if not 0 < size <= 8 * 1024 * 1024:
                return self.send_error(413)
            body = self.request_body(size)
            message = json.loads(body)
        except ValueError:
            return self.send_error(400)
        if not isinstance(message, dict) or message.get("model") != meter.model:
            return self.send_error(400)
        index = meter.reserve(message)
        if index is None:
            return self.send_error(400, "Trial request cap reached")
        try:
            self.forward(index, message, body)
        finally:
            meter.finish(index)

    def relay(self, line):
        self.wfile.write(line)

    def forward(self, index, message, body):
        meter = self.server.meter
        effort = message.get("reasoning_effort")
        if effort not in (None, "none", "minimal", "low", "medium", "high", "xhigh", "max"):
            effort = "other"
        meter.observe(index, effort=effort)
        # No redirects, caller-chosen upstream paths or pass-through headers.
        base = meter.endpoint
        client = (
            http.client.HTTPSConnection if base.scheme == "https" else http.client.HTTPConnection
        )
        conn = client(base.hostname, base.port, timeout=90)
        sent = False
        try:
            conn.request(
                "POST",
                base.path.rstrip("/") + "/chat/completions",
                body,
                {"Authorization": "Bearer " + meter.key, "Content-Type": "application/json"},
            )
            reply = conn.getresponse()
            meter.observe(index, status=reply.status)
            if reply.status != 200:
                return self.send_error(reply.status)
            media_type = reply.getheader("Content-Type", "")
            self.send_response(200)
            self.send_header("Content-Type", media_type or "text/event-stream")
            self.end_headers()
            sent = True
            routes = set()
            limit = OutputLimit(message)
            if not message.get("stream") and "text/event-stream" not in media_type.lower():
                payload = reply.read()
                self.publish(index, usage(payload, routes, limit), routes, limit)
                self.wfile.write(payload)
                return

            # Observe complete SSE events without changing the bytes sent to the CLI.
            data = []
            connected = True
            final = None, None
            # HTTPResponse splits on LF. SSE also allows a bare CR separator.
            for line in (part for raw in reply for part in raw.splitlines(keepends=True)):
                if line.startswith(b"data:"):
                    data.append(line[5:].removeprefix(b" ").rstrip(b"\r\n"))
                elif line in (b"\n", b"\r", b"\r\n") and data:
                    payload = b"\n".join(data)
                    data.clear()
                    if payload.strip() == b"[DONE]":
                        self.publish(index, final, routes, limit)
                        if connected:
                            self.relay(line)
                        return
                    final = usage(payload, routes, limit)
                if connected:
                    try:
                        self.relay(line)
                    except (BrokenPipeError, ConnectionResetError):
                        # Finish metering this existing response after a client exit.
                        connected = False
            # A truncated stream can contain earlier cumulative counts.
            self.publish(index, (None, None), routes)
        except (OSError, http.client.HTTPException):
            if not sent:
                self.send_error(502)
        finally:
            conn.close()
