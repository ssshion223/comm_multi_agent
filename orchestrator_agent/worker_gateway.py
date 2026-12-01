import asyncio
from typing import Any
from ops_agent.body import OpsAgent
from route_agent.body import RouteAgent
class WorkerGateway:
    def __init__(self, ops_agent: OpsAgent, route_agent: RouteAgent):
        self.ops_agent = ops_agent
        self.route_agent = route_agent

    def ops_initialize(self) -> bool:
        success = self.ops_agent.start_initial_acquire()
        return success

    def start_event_polling(self):
        self.ops_agent.start_event_polling()

    def event_handle_update(self):
        pass

    def initial_plan_routes(self, ops_snapshot):
        return self.route_agent.start(ops_snapshot)