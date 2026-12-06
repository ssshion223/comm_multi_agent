from abc import abstractmethod, ABC
from typing import TypeVar

from a2a.helpers import (
    get_data_parts,
    new_data_part,
    new_task_from_user_message,
    new_text_message
)
from a2a.server.agent_execution import AgentExecutor, RequestContext
from a2a.server.events import EventQueue
from a2a.server.tasks import TaskUpdater
from a2a.types import TaskState


ExecutorT = TypeVar("ExecutorT", bound="BaseAgentExecutor")


class BaseAgentExecutor(AgentExecutor, ABC):
    def __init__(self):
        super().__init__()

    async def execute(self, context: RequestContext, event_queue: EventQueue):
        task = new_task_from_user_message(context.message)
        await event_queue.enqueue_event(task)

        updater = TaskUpdater(
            event_queue=event_queue,
            task_id=task.id,
            context_id=task.context_id
        )
        data_parts = get_data_parts(context.message.parts)
        request = data_parts[0]
        result = await self.dispatch(request)
        await updater.add_artifact(
            parts=[new_data_part(result, media_type="application/json")]
        )
        await updater.update_status(
            state=TaskState.TASK_STATE_COMPLETED,
            message=new_text_message("Agent completed")
        )

    @abstractmethod
    async def dispatch(self, request: dict) -> dict:
        ...

    async def cancel(self, context: RequestContext, event_queue: EventQueue) -> None:
        pass


# def create_agent_executor(
#     executor_type: type[ExecutorT],
#     *args,
#     **kwargs,
# ) -> ExecutorT:
#     return executor_type(*args, **kwargs)
