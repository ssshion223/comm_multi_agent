from .network_sensor import NetworkSensor
from .topology_manager import TopologyManager
from .link_budget_analyzer import LinkBudgetAnalyzer
from .state import PerceptionGraphState
from langgraph.graph import START, END, StateGraph

class PerceptionWorkflow:
    def __init__(self):
        self.network_sensor = NetworkSensor()
        self.topology_manager = TopologyManager()
        self.link_budget_analyzer = LinkBudgetAnalyzer()
        self.graph = self._build_graph()
    def _initial_perception(self, state: PerceptionGraphState):
        try:
            acquired = self.network_sensor.initial_acquire()
            if acquired is False:
                raise RuntimeError("initial acquisition failed")
            self.topology_manager.load()
            self.link_budget_analyzer.load_services()
            self.network_sensor.start_event_poll()
            return {"initial_acquired": True, "error": None}
        except Exception:
            return {"initial_acquired": False, "error": "initial acquisition failed"}
        
    def _sync_net_state(self, state: PerceptionGraphState):
        try:
            events = self.network_sensor.drain_events()
            self.topology_manager.topo_event_update(events)
            self.link_budget_analyzer.service_event_update(events, self.network_sensor.client)
            return {"sync_net_state": True, "error": None}
        except Exception:
            return {"sync_net_state": False, "error": "sync net state failed"}

    def _link_resource_assessment(self, state: PerceptionGraphState):
        try:
            self.link_budget_analyzer.link_budget_compute(self.topology_manager.topology)
            return {"link_assessment": True, "error": None}
        except Exception:
            return {"link_assessment": False, "error": "link assessment failed"}

    def _build_snapshot(self, state: PerceptionGraphState):
        try:
            return {"build_snapshot": True}
        except Exception:
            return {"error": "build snapshot failed"}

    def _build_graph(self):
        builder = StateGraph(PerceptionGraphState)
        builder.add_node("INITIAL_PERCEPTION", self._initial_perception)
        builder.add_node("SYNC_NET_STATE", self._sync_net_state)
        builder.add_node("LINK_RESOURCE_ASSESSMENT", self._link_resource_assessment)
        builder.add_node("BUILD_SNAPSHOT", self._build_snapshot)
        builder.add_conditional_edges(
            START,
            self._route_entry,
            {
                "ops_initialize": "INITIAL_PERCEPTION",
                "ops_net_sync": "SYNC_NET_STATE"
            }
        )
        builder.add_edge("INITIAL_PERCEPTION", "LINK_RESOURCE_ASSESSMENT")
        builder.add_edge("SYNC_NET_STATE", "LINK_RESOURCE_ASSESSMENT")
        builder.add_edge("LINK_RESOURCE_ASSESSMENT", "BUILD_SNAPSHOT")
        builder.add_edge("BUILD_SNAPSHOT", END)
        return builder.compile()

    @staticmethod
    def _route_entry(state: PerceptionGraphState):
        if state.get("initial_acquired", False):
            return "ops_net_sync"
        return "ops_initialize"

    async def perception_initalize(self):
        return await self.graph.ainvoke({
            "initialize_acquired": False,
            "error": None
        })

    async def perception_sync_net_state(self):
        return await self.graph.ainvoke({
            "initialize_acquired": True,
            "error": None
        })