from ops_agent.body import OpsAgent
from route_agent.body import RouteAgent


class WorkerGateway:
    def __init__(self, ops_agent: OpsAgent, route_agent: RouteAgent):
        self.ops_agent = ops_agent
        self.route_agent = route_agent

    def ops_initialize(self) -> bool:
        return self.ops_agent.start_initial_acquire()

    def start_event_polling(self):
        self.ops_agent.start_event_polling()

    def has_pending_events(self) -> bool:
        return self.ops_agent.has_pending_events()

    def ops_update(self) -> dict:
        self.ops_agent.update()
        return self.ops_agent.get_data()

    def route_initialize(self):
        return self.route_agent.start(self.ops_agent.get_data())

    def route_update(self, affected_services):
        data = self.ops_agent.get_data()
        data["affected_services"] = affected_services
        return self.route_agent.start(data)
