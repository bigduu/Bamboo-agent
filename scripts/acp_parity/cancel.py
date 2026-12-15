"""Interrupt real model and permission waits, and verify process group cleanup."""
import asyncio
import subprocess
from pathlib import Path
import sys
import tempfile

from client import Client
from permissions import operation
from provider import Provider


async def stopped(group):
    for _ in range(50):
        groups = subprocess.check_output(["ps", "-A", "-o", "pgid="], text=True)
        if str(group) not in groups.split():
            return
        await asyncio.sleep(0.1)
    raise RuntimeError("adapter process group survived")


async def verify(agent, binary, permission):
    with tempfile.TemporaryDirectory() as temp:
        async with Provider(agent) as p:
            async with Client(binary, Path(temp), p) as c:
                await c.start()
                group = c.process.pid
                pending = asyncio.Event()
                marker = c.workspace / "must-not-exist"
                if permission:
                    p.tool = operation(agent, marker, "denied")
                    c.permission = lambda params: pending.set()
                else:
                    p.hold = pending
                task = asyncio.create_task(c.prompt("Test cancellation"))
                try:
                    await asyncio.wait_for(pending.wait(), 15)
                    if task.done():
                        raise RuntimeError("turn ended before cancellation")
                    await c.send(method="session/cancel", params=dict(sessionId=c.session))
                    stop = await asyncio.wait_for(task, 10)
                    if stop != "cancelled" or p.reply in c.text:
                        raise RuntimeError("wrong cancellation outcome", stop)
                finally:
                    if not task.done():
                        task.cancel()
                    await asyncio.gather(task, return_exceptions=True)
            await stopped(group)
            if marker.exists():
                raise RuntimeError("operation executed while approval was outstanding")
            print(agent, "permission" if permission else "provider", "cancelled")


async def unresponsive():
    with tempfile.TemporaryDirectory() as temp:
        home = Path(temp)
        stub = home / "blocked"
        stub.write_text("#!/bin/sh\ntrap '' TERM\nsleep 90 &\necho started\nwait\n")
        stub.chmod(0o700)
        async with Provider("claude") as p, Client(stub, home, p) as c:
            group = c.process.pid
            if await asyncio.wait_for(c.process.stdout.readline(), 3) != b"started\n":
                raise RuntimeError("blocked subprocess failed to launch")
            await c.send(method="session/cancel", params=dict(sessionId="ignored"))
        await stopped(group)
        print("unresponsive process group stopped")


if __name__ == "__main__":
    asyncio.run(asyncio.wait_for(unresponsive(), 10))
    for wait in (False, True):
        asyncio.run(asyncio.wait_for(verify(sys.argv[1], Path(sys.argv[2]).absolute(), wait), 45))
