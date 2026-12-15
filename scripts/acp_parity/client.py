"""Minimal ACP v1 test client. Only synthetic credentials are provisioned."""
import asyncio
import json
import os
import signal


class Rejected(Exception):
    pass


def environment(home, provider):
    env = {key: os.environ[key] for key in ("PATH", "LANG") if key in os.environ}
    env.update(HOME=str(home), TMPDIR=str(home / "tmp"), CODEX_HOME=str(home / "codex"),
               CLAUDE_CONFIG_DIR=str(home / "claude"), CLAUDE_CODE_MAX_RETRIES="0", MAX_RETRIES="0", DISABLE_TELEMETRY="1",
               DISABLE_ERROR_REPORTING="1", CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC="1",
               NO_BROWSER="1")
    if provider.agent == "claude":
        env.update(ENABLE_TOOL_SEARCH="false", ANTHROPIC_BASE_URL=provider.url, ANTHROPIC_API_KEY=provider.key)
    else:
        config = dict(model_provider="bamboo", model_providers=dict(bamboo=dict(
            name="Bamboo", base_url=provider.url + "/v1", wire_api="responses",
            env_key="BAMBOO_TEST_TOKEN")), model="gpt-5.4",
            features=dict(shell_snapshot=False), analytics=dict(enabled=False))
        env.update(CODEX_CONFIG=json.dumps(config), MODEL_PROVIDER="bamboo",
                   INITIAL_AGENT_MODE="read-only", BAMBOO_TEST_TOKEN=provider.key)
    return env


class Client:
    def __init__(self, binary, home, provider):
        self.binary, self.home, self.provider = binary, home, provider
        self.workspace = home / "workspace"
        self.sequence = 0
        self.text = ""
        self.session = None
        self.permission = None
        self.requests = set()
        self.mode = "default" if provider.agent == "claude" else "read-only"
        self.claude_options = {}
        self.env = environment(home, provider)
        self.keys = {provider.key}

    def use_rotating_token(self):
        path = self.home / "token"
        config = json.loads(self.env["CODEX_CONFIG"])
        provider = config["model_providers"]["bamboo"]
        del provider["env_key"]
        del self.env["BAMBOO_TEST_TOKEN"]
        provider["auth"] = dict(command="/bin/cat", args=[str(path)],
                                timeout_ms=5000, refresh_interval_ms=1)
        self.env["CODEX_CONFIG"] = json.dumps(config)
        self.install_token()

    def install_token(self):
        self.keys.add(self.provider.key)
        path = self.home / "token"
        path.touch(mode=0o600)
        path.write_text(self.provider.key + "\n")

    async def __aenter__(self):
        self.workspace.mkdir(exist_ok=True)
        (self.home / "tmp").mkdir(exist_ok=True)
        (self.home / "codex").mkdir(exist_ok=True)
        self.process = await asyncio.create_subprocess_exec(
            str(self.binary), cwd=self.workspace, env=self.env, start_new_session=True,
            stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.DEVNULL, limit=1024 * 1024)
        return self

    async def __aexit__(self, *args):
        try:
            os.killpg(self.process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        await self.process.wait()

    async def send(self, **frame):
        self.process.stdin.write(json.dumps(dict(jsonrpc="2.0", **frame)).encode() + b"\n")
        await self.process.stdin.drain()

    async def request(self, method, **params):
        self.sequence += 1
        await self.send(id=self.sequence, method=method, params=params)
        while True:
            raw = await self.process.stdout.readline()
            if not raw or any(k.encode() in raw for k in self.keys):
                raise RuntimeError("process exited or revealed credential")
            msg = json.loads(raw)
            if msg.get("jsonrpc") != "2.0":
                raise RuntimeError("bad ACP version")
            if "method" in msg:
                if "id" in msg:
                    if (method != "session/prompt" or msg["method"] != "session/request_permission"
                            or not self.permission or msg["params"].get("sessionId") != self.session
                            or msg["id"] in self.requests):
                        raise RuntimeError("unexpected agent request")
                    self.requests.add(msg["id"])
                    outcome = self.permission(msg["params"])
                    if outcome is not None:
                        await self.send(id=msg["id"], result=dict(outcome=outcome))
                if method == "session/prompt" and msg["method"] == "session/update":
                    if msg["params"]["sessionId"] != self.session:
                        raise RuntimeError("session mismatch")
                    update = msg["params"]["update"]
                    if update["sessionUpdate"] == "agent_message_chunk":
                        self.text += update["content"]["text"]
                        if len(self.text) > 4 * 1024 * 1024 or any(k in self.text for k in self.keys):
                            raise RuntimeError("oversized output or credential disclosure")
                continue
            if msg.get("id") != self.sequence:
                raise RuntimeError("unexpected response")
            if "error" in msg:
                raise Rejected(method, msg["error"]["code"])
            return msg["result"]

    async def start(self, previous=None):
        init = await self.request("initialize", protocolVersion=1, clientCapabilities={})
        info = init["agentInfo"]
        agent = self.provider.agent
        expected = "@agentclientprotocol/" + ("claude-agent-acp" if agent == "claude" else "codex-acp")
        if init.get("protocolVersion") != 1 or info["name"] != expected:
            raise RuntimeError("unexpected adapter")
        self.version = info["version"]
        params = dict(cwd=str(self.workspace), mcpServers=[])
        if agent == "claude":
            options = dict(settingSources=[], strictMcpConfig=True,
                           allowDangerouslySkipPermissions=False)
            options.update(self.claude_options)
            params["_meta"] = dict(claudeCode=dict(options=options))
        if previous is None:
            result = await self.request("session/new", **params)
            self.session = result["sessionId"]
        else:
            if init["agentCapabilities"].get("loadSession") is not True:
                raise RuntimeError("missing session loading capability")
            self.session = previous
            result = await self.request("session/load", sessionId=previous, **params)
            if result.get("sessionId", previous) != previous:
                raise RuntimeError("session identity changed")
        mode = self.mode
        if result["modes"]["currentModeId"] != mode:
            await self.request("session/set_mode", sessionId=self.session, modeId=mode)

    async def prompt(self, text):
        self.text = ""
        result = await self.request("session/prompt", sessionId=self.session,
                                    prompt=[dict(type="text", text=text)])
        return result["stopReason"]
