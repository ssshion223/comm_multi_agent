"""Local process control used by A2A lifecycle handlers."""

import asyncio
import os
import re


def switch_id(request):
    value = request["payload"]["switch_id"]
    if not isinstance(value, str) or not re.fullmatch(r"[0-9a-f]{32}", value):
        raise ValueError("Invalid switch_id")
    return value


def generation_status():
    return {"status": "success", "payload": {"generation": os.getenv("AGENT_GENERATION", "")}}


async def request_restart(value):
    path = os.environ["AGENT_CONTROL_SOCKET"]
    reader, writer = await asyncio.wait_for(asyncio.open_unix_connection(path), 3)
    try:
        writer.write((value + "\n").encode())
        await writer.drain()
        if await asyncio.wait_for(reader.readline(), 3) != b"ok\n":
            raise RuntimeError("Local agent supervisor declined restart")
    finally:
        writer.close()
        await writer.wait_closed()
