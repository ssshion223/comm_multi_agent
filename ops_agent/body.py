from perception import PerceptionWorkflow

class OpsAgent:
    def __init__(self):
        self.perception_workflow = PerceptionWorkflow()


    # def _has_pending_events(self) -> bool:
    #     return not self.network_sensor.event_queue.empty()

    def close(self):
        self.network_sensor.close()
