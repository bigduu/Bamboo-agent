"""Real local ACP authentication, key rotation and revocation checks."""
import asyncio
import secrets
import sys
import tempfile
from pathlib import Path

from client import Client, Rejected
from provider import Provider


async def success(c, p):
    marker = "authentication test " + secrets.token_hex(10)
    p.reply = "ACK-" + secrets.token_hex(12)
    result = await c.prompt(marker)
    if result != "end_turn" or p.reply not in c.text or not any(
            marker in str(body) for body in p.accepted):
        raise RuntimeError("authenticated reply missing")


async def verify(agent, binary, rotating=False):
    with tempfile.TemporaryDirectory() as temp:
        async with Provider(agent) as p:
            c = Client(binary, Path(temp), p)
            if rotating:
                c.use_rotating_token()
            async with c:
                await c.start()
                await success(c, p)
                if rotating:
                    p.key = secrets.token_hex(24)
                    c.install_token()
                    await success(c, p)
                if p.denied:
                    raise RuntimeError("unexpected unauthorized request")
                p.revoked = True
                try:
                    await c.prompt("revoked test")
                except Rejected as error:
                    if error.args != ("session/prompt", -32000):
                        raise
                else:
                    raise RuntimeError("missing ACP authentication error")
                if not p.denied or p.reply in c.text:
                    raise RuntimeError("revocation not enforced")
                print(agent, c.version, "rotating" if rotating else "environment",
                      "authenticated and revoked")


if __name__ == "__main__":
    if len(sys.argv) != 3 or sys.argv[1] not in ("claude", "codex"):
        sys.exit("Usage: python3 auth.py claude|codex /path/to/trusted-adapter")
    agent, binary = sys.argv[1], Path(sys.argv[2]).absolute()
    for rotating in ([False, True] if agent == "codex" else [False]):
        asyncio.run(asyncio.wait_for(verify(agent, binary, rotating), 60))
