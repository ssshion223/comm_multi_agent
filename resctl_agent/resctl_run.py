from .a2a import create_resctl_server
from .body import ResctlAgent
from http_utility.sim_client import SimClient


def main():
    # A preempted batch can hand its pending GETs to the next invocation
    # without waiting for the read pool to shut down on the emergency path.
    client = SimClient()
    try:
        server = create_resctl_server(resctl_agent=ResctlAgent(client))
        server.run()
    finally:
        client.close()


if __name__ == "__main__":
    import logging
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)
    main()
