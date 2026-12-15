"""Exercise stored conversations across ACP process restarts."""
import asyncio
import json
from pathlib import Path
import secrets
import sys
import tempfile
import uuid

from client import Client, Rejected
from provider import Provider


async def verify(agent, binary):
    with tempfile.TemporaryDirectory() as temp:
        home = Path(temp)
        async with Provider(agent) as p:
            first = "first user " + secrets.token_hex(9)
            answer = p.reply
            async with Client(binary, home, p) as c:
                await c.start()
                if await c.prompt(first) != "end_turn" or answer not in c.text:
                    raise RuntimeError("initial turn did not complete")
                session = c.session
            p.accepted.clear()
            p.reply = "second answer " + secrets.token_hex(9)
            second = "next user " + secrets.token_hex(9)
            async with Client(binary, home, p) as c:
                await c.start(session)
                if await c.prompt(second) != "end_turn" or p.reply not in c.text or answer in c.text:
                    raise RuntimeError("restored turn replayed output or lost new text")
                if not any(all(s in str(body) for s in (first, answer, second))
                           for body in p.accepted):
                    raise RuntimeError("prior context did not reach the model")
            print(agent, "restored prior context without duplicate output")
            async with Client(binary, home, p) as c:
                try:
                    await c.start(str(uuid.uuid4()))
                except Rejected as exc:
                    if exc.args[0] != "session/load":
                        raise
                else:
                    raise RuntimeError("accepted unknown conversation")
            print(agent, "unknown identity rejected")
            if agent == "codex":
                alternate = Client(binary, home, p)
                config = json.loads(alternate.env["CODEX_CONFIG"])
                config["model_provider"] = "other"
                config["model_providers"]["other"] = config["model_providers"].pop("bamboo")
                alternate.env.update(CODEX_CONFIG=json.dumps(config), MODEL_PROVIDER="other")
                async with alternate:
                    try:
                        await alternate.start(session)
                    except Rejected as exc:
                        if exc.args[0] != "session/load":
                            raise
                    else:
                        raise RuntimeError("loaded a session on a different provider")
                print(agent, "different provider rejected")


if __name__ == "__main__":
    asyncio.run(asyncio.wait_for(verify(sys.argv[1], Path(sys.argv[2]).absolute()), 60))
