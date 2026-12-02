import json
from pathlib import Path

from .data_class import QoS, Service, NetworkTopology

SERVICE_PATH = Path(__file__).resolve().parent.parent / "json" / "services.json"

class LinkBudgetAnalyzer:
    def __init__(self):
        self.services: dict[str, Service] = {}
        self.affected_services: dict[str, Service] = {}
        self.residual_bw: dict[str, int] = {}

    def load_services(self): 
        with open(SERVICE_PATH, "r", encoding="utf-8") as f:
            service_data = json.load(f)
        services: dict[str, Service] = {}
        for item in service_data.values():
            item = item["data"]
            requirement = item["requirement"]
            service_id = item["serviceId"]
            service_path = item["path"]
            paths = [
                segment["id"]
                for segment in service_path["segments"]
                if segment["type"] == "link"
            ] if service_path else []
            if service_id.startswith("BGV"):
                category = "background"
            elif service_id.startswith("TSV"):
                category = "test"
            service = Service(
                service_id=service_id,
                category=category,
                service_type=item["serviceType"],
                src_node_id=item["srcNodeId"],
                dst_node_id=item["dstNodeId"],
                priority=item["priority"],
                status=item["status"] == "running",
                requirement=QoS(
                    delay_ms=requirement["delayMs"],
                    jitter_ms=requirement["jitterMs"],
                    bandwidth_bps=int(requirement["bandwidthBps"]),
                    ber=requirement["ber"],
                    packet_loss_rate=requirement["packetLossRate"],
                ),
                paths=paths,
            )
            services[service.service_id] = service

        self.services = services
        return self.services

    def service_update(self, event_list: list[dict], client):
        for event in event_list:
            event_type = event["type"]
            if event_type != "service_state_changed":
                continue
            service_id = event["payload"]["serviceId"]
            status = event["payload"]["status"]
            is_running = status == "running"

            if service_id in self.services:
                service = self.services[service_id]
                service.status = is_running
            else:
                if is_running:
                    service_res = client.get_json(
                        path=f"/services/{service_id}"
                    )
                    service_data = service_res["data"]
                    requirement = service_data["requirement"]
                    service_path = service_data["path"]
                    paths = [
                        segment["id"]
                        for segment in service_path["segments"]
                        if segment["type"] == "link"
                    ]

                    if service_id.startswith("BGV"):
                        category = "background"
                    elif service_id.startswith("TSV"):
                        category = "test"

                    service = Service(
                        service_id=service_id,
                        category=category,
                        service_type=service_data["serviceType"],
                        src_node_id=service_data["srcNodeId"],
                        dst_node_id=service_data["dstNodeId"],
                        priority=service_data["priority"],
                        status=is_running,
                        requirement=QoS(
                            delay_ms=requirement["delayMs"],
                            jitter_ms=requirement["jitterMs"],
                            bandwidth_bps=int(requirement["bandwidthBps"]),
                            ber=requirement["ber"],
                            packet_loss_rate=requirement["packetLossRate"],
                        ),
                        paths=paths,
                    )
                    self.services[service_id] = service

    @staticmethod
    def _service_directed_hops(
        service: Service,
        topology: NetworkTopology,
    ) -> list[str]:
        """Resolve an ordered service path into directed link usage."""
        current_node_id = service.src_node_id
        directed_hops: list[str] = []

        for link_id in service.paths:
            link = topology.links.get(link_id)
            if link is None:
                raise ValueError(
                    f"Unknown link {link_id} in service {service.service_id}"
                )

            if current_node_id == link.src_node_id:
                directed_link_id = f"pos-{link_id}"
                next_node_id = link.dst_node_id
            elif current_node_id == link.dst_node_id:
                directed_link_id = f"neg-{link_id}"
                next_node_id = link.src_node_id
            else:
                raise ValueError(
                    f"Discontinuous path in service {service.service_id} "
                    f"at link {link_id}"
                )

            directed_hops.append(directed_link_id)
            current_node_id = next_node_id

        if current_node_id != service.dst_node_id:
            raise ValueError(
                f"Path endpoint mismatch for service {service.service_id}: "
                f"expected {service.dst_node_id}, got {current_node_id}"
            )

        return directed_hops

    def res_bw_update(self, topology: NetworkTopology):
        residual_bw: dict[str, int] = {}

        for link_id, link in topology.links.items():
            capacity = link.link_qos.bandwidth_bps if link.up else 0
            residual_bw[f"pos-{link_id}"] = capacity
            residual_bw[f"neg-{link_id}"] = capacity

        for service in self.services.values():
            if not service.status:
                continue
            if service.category != "background":
                continue

            for edge in self._service_directed_hops(service, topology):
                residual_bw[edge] -= service.requirement.bandwidth_bps

        self.residual_bw = residual_bw

    # def compute_affected_services(
    #         self,
    #         topology: NetworkTopology,
    #         ) -> dict[str, Service]:
    #     self.affected_services = {}

    #     for service in self.services.values():
    #         if service.category != "test":
    #             continue

    #         requirement = service.requirement

    #         for link_id in service.paths:
    #             link = topology.links.get(link_id)

    #             if link is None or not link.up:
    #                 self.affected_services[service.service_id] = service
    #                 break

    #             params = link.link_qos
    #             if (
    #                     params.delay_ms > requirement.delay_ms
    #                     or params.jitter_ms > requirement.jitter_ms
    #                     or params.bandwidth_bps
    #                     < requirement.bandwidth_bps
    #                     or params.ber > requirement.ber
    #                     or params.packet_loss_rate
    #                     > requirement.packet_loss_rate
    #                     ):
    #                 self.affected_services[service.service_id] = service
    #                 break

    #     return self.affected_services
