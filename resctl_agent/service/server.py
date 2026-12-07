"""Run with: python -m resctl_agent.service.server --port 9003."""
import argparse

from a2a.types import AgentSkill

from a2a_utility.a2a_agent_card import create_agent_card
from a2a_utility.a2a_server import create_agent_server
from .executor import ResctlExecutor


def create_server(port: int = 9003, max_concurrency: int = 1):
    host = '127.0.0.1'
    executor = ResctlExecutor(max_concurrency=max_concurrency)
    card = create_agent_card(
        name='resctl_agent',
        description='Directional-capacity routing and fallback conflict planning; automatic route submission.',
        url=f'http://{host}:{port}/',
        skills=[AgentSkill(
            id='route_planning', name='Resource-control route planning',
            description='Plan routes from network_topo, clusters_graph, link_res and services.',
            tags=['routing', 'resource-control'],
            input_modes=['application/json'], output_modes=['application/json'])])
    return create_agent_server(agent_executor=executor, agent_card=card,
                               host=host, port=port)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--port', type=int, default=9003)
    parser.add_argument('--max-concurrency', type=int, default=1)
    args = parser.parse_args()
    create_server(args.port, args.max_concurrency).run()


if __name__ == '__main__':
    main()
