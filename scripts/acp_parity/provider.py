"""Deterministic loopback Messages and Responses streams for real ACP agents."""
import asyncio
import json
import secrets


def messages(model, text):
    usage = dict(input_tokens=12, output_tokens=1)
    message = dict(type="message", id="msg_" + secrets.token_hex(8), role="assistant",
                   content=[], model=model, stop_reason=None, usage=usage)
    yield dict(type="message_start", message=message)
    yield dict(type="content_block_start", index=0, content_block=dict(type="text", text=""))
    yield dict(type="content_block_delta", index=0, delta=dict(type="text_delta", text=text))
    yield dict(type="content_block_stop", index=0)
    yield dict(type="message_delta", delta=dict(stop_reason="end_turn", stop_sequence=None),
               usage=usage)
    yield dict(type="message_stop")


def responses(model, text):
    response = dict(id="resp_" + secrets.token_hex(8), object="response", status="in_progress",
                    model=model, output=[])
    item = dict(id="msg_" + secrets.token_hex(8), type="message", role="assistant")
    part = dict(type="output_text", text=text, annotations=[])
    yield dict(type="response.created", response=response)
    yield dict(type="response.output_item.added", output_index=0,
               item=dict(item, status="in_progress", content=[]))
    yield dict(type="response.output_text.delta", output_index=0, content_index=0,
               item_id=item["id"], delta=text)
    done = dict(item, status="completed", content=[part])
    yield dict(type="response.output_item.done", output_index=0, item=done)
    yield dict(type="response.completed", response=dict(
        response, status="completed", output=[done],
        usage=dict(input_tokens=12, output_tokens=4, total_tokens=16)))


class Provider:
    def __init__(self, agent):
        self.agent = agent
        self.key = secrets.token_hex(24)
        self.reply = "ACK-" + secrets.token_hex(8)
        self.accepted = []
        self.denied = 0
        self.revoked = False
        self.hold = None
        self.tool = None
        self.commentary = False
        self.call = None

    async def __aenter__(self):
        self.server = await asyncio.start_server(self.serve, "127.0.0.1", 0)
        self.url = "http://127.0.0.1:" + str(self.server.sockets[0].getsockname()[1])
        return self

    async def __aexit__(self, *args):
        self.server.close()
        await self.server.wait_closed()

    async def serve(self, reader, writer):
        try:
            await asyncio.wait_for(self.handle(reader, writer), 30)
        except (ConnectionError, asyncio.IncompleteReadError, asyncio.TimeoutError):
            pass
        finally:
            writer.close()

    async def handle(self, reader, writer):
        head = (await reader.readuntil(b"\r\n\r\n")).decode("latin1").split("\r\n")
        headers = dict((k.lower(), v.strip()) for k, v in
                       (line.split(":", 1) for line in head[1:] if ":" in line))
        method, path, _ = head[0].split()
        path = path.split("?")[0]
        size = int(headers.get("content-length", 0))
        if size > 8 * 1024 * 1024 or size < 0:
            return
        body = await reader.readexactly(size)
        claude = self.agent == "claude"
        route = "/v1/messages" if claude else "/v1/responses"
        if method != "POST" or path != route:
            writer.write(b"HTTP/1.1 404 Not Found\r\nConnection: close\r\n\r\n{}")
        elif self.revoked or (headers.get("x-api-key") != self.key if claude else
                             headers.get("authorization") != "Bearer " + self.key):
            self.denied += 1
            writer.write(b'HTTP/1.1 401 Unauthorized\r\nContent-Type: application/json\r\n'
                         b'Connection: close\r\n\r\n{"type":"error","error":{"type":'
                         b'"authentication_error","message":"revoked"}}')
        else:
            request = json.loads(body)
            self.accepted.append(request)
            writer.write(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n"
                         b"Connection: close\r\n\r\n")
            stream = messages if claude else responses
            if self.hold and request.get("tools"):
                self.hold.set()
                await reader.read()
                return
            events = stream(request["model"], self.reply)
            if self.tool and request.get("tools"):
                name, args = self.tool
                self.tool = None
                self.call = "call_" + secrets.token_hex(9)
                events = tool_stream(self.agent, request["model"], name, args, self.call, self.commentary)
            for index, event in enumerate(events):
                if not claude:
                    event["sequence_number"] = index
                writer.write(f"event: {event['type']}\ndata: {json.dumps(event)}\n\n".encode())
        await writer.drain()


def tool_stream(agent, model, name, args, call, commentary=False):
    if agent == "claude":
        start, _, _, _, delta, stop = messages(model, "")
        yield start
        yield dict(type="content_block_start", index=0, content_block=dict(
            type="tool_use", id=call, name=name, input={}))
        yield dict(type="content_block_delta", index=0, delta=dict(
            type="input_json_delta", partial_json=json.dumps(args)))
        yield dict(type="content_block_stop", index=0)
        delta["delta"]["stop_reason"] = "tool_use"
        yield delta
        yield stop
    else:
        start, added, delta, done, stop = responses(model, "progress only")
        item = dict(id="fc_" + secrets.token_hex(8), type="function_call",
                    name=name, call_id=call, arguments=json.dumps(args))
        yield start
        if commentary:
            for event in (added, done):
                event["item"]["phase"] = "commentary"
            yield added
            yield delta
            yield done
        index = int(commentary)
        yield dict(type="response.output_item.added", output_index=index,
                   item=dict(item, arguments=""))
        yield dict(type="response.output_item.done", output_index=index, item=item)
        stop["response"]["output"] = [done["item"], item] if commentary else [item]
        yield stop
