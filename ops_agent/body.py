from .link_budget_analyzer import LinkBudgetAnalyzer
from .topology_manager import TopologyManager
from .network_sensor import NetworkSensor

class OpsAgent:
    def __init__(self):
        self.topology_manager = TopologyManager()
        self.link_budget_analyzer = LinkBudgetAnalyzer()
        self.network_sensor = NetworkSensor()

    def initial_perception(self):
        try:
            self._start_initial_acquire()
        except Exception:
            pass

    def sync_net_state(self):
        try:
            self._update()
        except Exception:
            pass

    def link_resource_assessment(self):
        try:
            self.link_budget_analyzer.res_bw_update(
                self.topology_manager.topology
            )
            self.link_budget_analyzer.compute_affected_services(
                self.topology_manager.topology
            )
        except Exception:
            pass

    def publish_snapshot(self):
        pass
    
    def _start_initial_acquire(self) -> bool:
        initial_acquired = self.network_sensor.initial_acquire()
        if initial_acquired:
            self.topology_manager.load()
            self.link_budget_analyzer.load_services()
            self.link_budget_analyzer.compute_initial_residual_bandwidth(
                self.topology_manager.topology)
            return True
        else:
            return False

    def _start_event_polling(self):
        self.network_sensor.start_event_poll()

    def _update(self):
        events = self.network_sensor.drain_events()
        self.topology_manager.update(events)
        self.link_budget_analyzer.service_update(
            events,
            self.network_sensor.client,
        )

    def _has_pending_events(self) -> bool:
        return not self.network_sensor.event_queue.empty()

    def _get_data(self):
        return {
            "link_res": dict(
                self.link_budget_analyzer.residual_bw
            ),
            "network_topo": self.topology_manager.topology,
            "clusters_graph": self.topology_manager.cluster_graph,
            "affected_services": dict(
                self.link_budget_analyzer.affected_services
            ),
        }

    def close(self):
        self.network_sensor.close()
