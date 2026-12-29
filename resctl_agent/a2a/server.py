import os

from a2a.types import AgentSkill
from config.configuration import resctl_url
from a2a_utility import create_agent_card, create_agent_server
from ..body import ResctlAgent
from .executor import create_resctl_agent_executor

DEFAULT_HOST = os.getenv("AGENT_BIND_HOST", "127.0.0.1")
DEFAULT_PORT = 9003


def create_resctl_server(
        resctl_agent: ResctlAgent | None = None,
        host=DEFAULT_HOST,
        port=DEFAULT_PORT,
        executor=None,
):
    if executor is None:
        if resctl_agent is None:
            raise ValueError("resctl_agent or executor is required")
        executor = create_resctl_agent_executor(resctl_agent)
    card = create_agent_card(
        name="resctl_agent", description="Route planning, fallback and route submission.",
        url=resctl_url.rstrip("/") + "/" if host == "0.0.0.0" else f"http://{host}:{port}/",
        skills=[AgentSkill(
            id="plan_path", name="Plan path",
            description="Plan and submit routes from a complete OPS snapshot.",
            tags=["routing", "resource-control"],
            input_modes=["application/json"], output_modes=["application/json"],
            examples=['{"type":"PLAN_PATH","payload":{"opsSnapshot":{}}}'])])
    return create_agent_server(
        agent_executor=executor,
        agent_card=card, host=host, port=port)


# def main():
#     parser = argparse.ArgumentParser(description=__doc__)
#     parser.add_argument("--host", default=DEFAULT_HOST)
#     parser.add_argument("--port", type=int, default=DEFAULT_PORT)
#     args = parser.parse_args()
#     create_resctl_server(ResctlAgent(), host=args.host, port=args.port).run()


# if __name__ == "__main__":
#     main()
