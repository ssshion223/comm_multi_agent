"""Run one agent as a replaceable child of a long-lived container process."""

import asyncio
from contextlib import suppress
import os
from pathlib import Path
import re
import signal
import sys
import tempfile


async def supervise(module):
    loop = asyncio.get_running_loop()
    stop = asyncio.Event()
    restart = asyncio.Event()
    pending = None
    generation = ""
    if hasattr(signal, "SIGHUP"):
        # run_nolog.sh backgrounds these supervisors without nohup.
        signal.signal(signal.SIGHUP, signal.SIG_IGN)
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)

    async def receive(reader, writer):
        nonlocal pending
        try:
            value = (await asyncio.wait_for(reader.readline(), 3)).decode().strip()
            if not re.fullmatch(r"[0-9a-f]{32}", value):
                writer.write(b"invalid\n")
            elif value == generation or pending == value:
                writer.write(b"ok\n")
            elif pending is None and not stop.is_set():
                pending = value
                restart.set()
                writer.write(b"ok\n")
            else:
                writer.write(b"busy\n")
            await writer.drain()
        finally:
            writer.close()
            await writer.wait_closed()

    with tempfile.TemporaryDirectory(prefix="agent-supervisor-") as directory:
        socket_path = str(Path(directory) / "control.sock")
        server = await asyncio.start_unix_server(receive, path=socket_path)
        async with server:
            while not stop.is_set():
                env = dict(os.environ, AGENT_CONTROL_SOCKET=socket_path,
                           AGENT_GENERATION=generation)
                child = await asyncio.create_subprocess_exec(sys.executable, "-m", module, env=env)
                finished = asyncio.create_task(child.wait())
                requested = asyncio.create_task(restart.wait())
                stopping = asyncio.create_task(stop.wait())
                try:
                    await asyncio.wait((finished, requested, stopping),
                                       return_when=asyncio.FIRST_COMPLETED)
                finally:
                    for task in (requested, stopping):
                        if not task.done():
                            task.cancel()
                    await asyncio.gather(requested, stopping, return_exceptions=True)
                    if child.returncode is None:
                        with suppress(ProcessLookupError):
                            child.terminate()
                        try:
                            await asyncio.wait_for(asyncio.shield(finished), 10)
                        except asyncio.TimeoutError:
                            if child.returncode is None:
                                with suppress(ProcessLookupError):
                                    child.kill()
                    await finished
                if pending is not None:
                    generation, pending = pending, None
                    restart.clear()
                elif not stop.is_set():
                    await asyncio.sleep(1)


if __name__ == "__main__":
    if hasattr(os, "setsid"):
        try:
            os.setsid()
        except OSError:
            pass
    asyncio.run(supervise(sys.argv[1]))
