from .perception import PerceptionWorkflow

class OpsAgent:
    def __init__(self):
        self.perception_workflow = PerceptionWorkflow()
        # self.report_workflow = 

    # def _has_pending_events(self) -> bool:
    #     return not self.network_sensor.event_queue.empty()
    async def perception_initial_acquire(self):
        return await self.perception_workflow.perception_initialize()

    async def perception_sync_net_state(self):
        return await self.perception_workflow.perception_sync_net_state()