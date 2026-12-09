from datetime import datetime

from .state import ReportGraphState


class ReportContextBuilder:
    async def process(self, state: ReportGraphState) -> dict:
        events = []

        for event in state["events"]:
            event_type = event["type"]
            payload = event["payload"]

            if event_type == "link_state_changed":
                events.append({
                    "事件类型": "链路状态变化",
                    "对象": payload["linkId"],
                })
            elif event_type == "node_state_changed":
                events.append({
                    "事件类型": "节点状态变化",
                    "对象": payload.get("nodeId", payload.get("node_id")),
                })
            elif event_type == "service_state_changed":
                events.append({
                    "事件类型": "业务状态变化",
                    "对象": payload["serviceId"],
                })

        return {
            "report_context": {
                "时间": datetime.now().astimezone().strftime(
                    "%Y-%m-%d %H:%M:%S"
                ),
                "事件": events,
                "重新分配路径的业务": state["assigned_services"] or [],
            },
            "report_context_built": True,
        }
