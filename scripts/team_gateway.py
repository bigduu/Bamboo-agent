"""Per-trial loopback meter for OpenAI Chat Completions, including auxiliary calls."""

import http.client
import json
import secrets
import threading
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit
from types import SimpleNamespace


def usage(line, routes):
    # The final usage trailer is cumulative. Never sum intermediate chunks.
    try:
        chunk = json.loads(line.removeprefix(b"data:").strip())
    except (ValueError, UnicodeError):
        return None
    if isinstance(chunk, dict) and isinstance(chunk.get("model"), str):
        routes.add(chunk["model"])
    if not isinstance(chunk, dict) or not isinstance(chunk.get("usage"), dict):
        return None
    item = chunk["usage"]
    counts = [item.get(k) for k in ("prompt_tokens", "completion_tokens", "total_tokens")]
    if any(type(n) is not int or n < 0 for n in counts) or sum(counts[:2]) != counts[2]:
        return None
    return tuple(counts)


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
        self.lock = threading.Lock()
        self.routes = set()
        self.calls = []
        self.exhausted = False

    def snapshot(self):
        with self.lock:
            return SimpleNamespace(
                calls=tuple(self.calls), routes=sorted(self.routes), exhausted=self.exhausted
            )

    def reserve(self):
        with self.lock:
            if len(self.calls) >= self.limit:
                self.exhausted = True
                return None
            self.calls.append(None)
            return len(self.calls) - 1

    @contextmanager
    def listen(self):
        with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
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

    def publish(self, index, counts, routes):
        meter = self.server.meter
        with meter.lock:
            meter.routes.update(routes)
            meter.calls[index] = counts

    def do_POST(self):
        meter = self.server.meter
        if self.path != "/v1/chat/completions" or not self.authorized():
            return self.send_error(403)
        try:
            size = int(self.headers.get("Content-Length", "0"))
            if not 0 < size <= 8 * 1024 * 1024:
                return self.send_error(413)
            body = self.rfile.read(size)
            message = json.loads(body)
        except ValueError:
            return self.send_error(400)
        if not isinstance(message, dict) or message.get("model") != meter.model:
            return self.send_error(400)
        index = meter.reserve()
        if index is None:
            return self.send_error(400, "Trial request cap reached")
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
            if reply.status != 200:
                return self.send_error(reply.status)
            self.send_response(200)
            self.send_header("Content-Type", reply.getheader("Content-Type", "text/event-stream"))
            self.end_headers()
            sent = True
            routes = set()
            final = None
            for line in reply:
                if line.startswith(b"data:") and line[5:].strip() == b"[DONE]":
                    self.publish(index, final, routes)
                    self.wfile.write(line)
                    return
                if line.startswith((b"data:", b"{")):
                    final = usage(line, routes)
                self.wfile.write(line)
            # A truncated stream can contain earlier cumulative counts.
            self.publish(index, None if message.get("stream") else final, routes)
        except (OSError, http.client.HTTPException):
            if not sent:
                self.send_error(502)
        finally:
            conn.close()
