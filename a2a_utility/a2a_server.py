import uvicorn
from contextlib import contextmanager
from a2a.server.agent_execution import AgentExecutor
from a2a.server.request_handlers import DefaultRequestHandler
from a2a.server.routes import create_agent_card_routes, create_jsonrpc_routes
from a2a.server.tasks import InMemoryTaskStore
from a2a.types import AgentCard
from starlette.applications import Starlette


class _NoSignalUVicornServer(uvicorn.Server):
    """Let the process launcher own signals when several apps share a loop."""

    @contextmanager
    def capture_signals(self):
        yield


class AgentServer:
    def __init__(self,
                 agent_executor: AgentExecutor,
                 agent_card: AgentCard,
                 host: str,
                 port: int):
        handler = DefaultRequestHandler(
            agent_executor=agent_executor,
            task_store=InMemoryTaskStore(),
            agent_card=agent_card
        )
        routes = [
            *create_agent_card_routes(agent_card),
            *create_jsonrpc_routes(handler, "/")
        ]
        self.app = Starlette(routes=routes)
        self.host = host
        self.port = port
        self._server: uvicorn.Server | None = None
    def run(self):
        uvicorn.run(self.app,
                    host=self.host,
                    port=self.port)

    async def run_async(self, *, install_signal_handlers: bool = True):
        config = uvicorn.Config(
            app=self.app,
            host=self.host,
            port=self.port,
        )
        server_class = (
            uvicorn.Server if install_signal_handlers else _NoSignalUVicornServer
        )
        server = server_class(config)
        self._server = server
        try:
            await server.serve()
        finally:
            self._server = None

    def stop(self):
        server = self._server
        if server is not None:
            server.should_exit = True


def create_agent_server(
    agent_executor: AgentExecutor,
    agent_card: AgentCard,
    host: str,
    port: int,
) -> AgentServer:
    return AgentServer(
        agent_executor=agent_executor,
        agent_card=agent_card,
        host=host,
        port=port,
    )
