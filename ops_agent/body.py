from perception import PerceptionWorkflow

class OpsAgent:
    def __init__(self):
        self.perception_workflow = PerceptionWorkflow()
        # self.report_workflow = 

    # def _has_pending_events(self) -> bool:
    #     return not self.network_sensor.event_queue.empty()
    async def perception_initial_acquire(self):
        return self.perception_workflow.perception_initalize()

    async def perception_sync_net_state(self):
        return self.perception_workflow.perception_sync_net_state()

    def close(self):
        self.network_sensor.close()
