"""Routing agent lifecycle and component orchestration."""
from .data_class import PlanningResult, RoutingInput, ServiceRequest
from .ops_input_adapter import RoutingInputAdapter
from .path_finder import PathFinder
from .route_planner import RoutePlanner


class RouteAgent:
    def __init__(self):
        self.path_finder: PathFinder | None = None
        self.route_planner: RoutePlanner | None = None
        self.services: list[ServiceRequest] = []
        self.result: PlanningResult | None = None

    def start(self, data: RoutingInput) -> PlanningResult:
        """Compute only affected_services from explicit data; no I/O or submission."""
        self.result = None
        self.path_finder = None
        self.route_planner = None
        self.services = []
        topology, clusters, services = RoutingInputAdapter.prepare(data)
        path_finder = PathFinder(topology, clusters)
        route_planner = RoutePlanner(topology)
        self.path_finder = path_finder
        self.route_planner = route_planner
        self.services = services
        self.result = route_planner.plan([path_finder.compute(s) for s in services])
        return self.result

    plan = start

