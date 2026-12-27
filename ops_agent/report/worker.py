import asyncio
import logging
import queue
from .workflow import ReportWorkflow
class ReportWorker:
    def __init__(self, job_queue: queue, report_workflow: ReportWorkflow):
        self.job_queue = job_queue
        self.report_workflow = report_workflow
        self.task = None

    def start(self):
        self.task = asyncio.create_task(self._run())

    async def _run(self):
        while True:
            job = await self.job_queue.get()

            try:
                await self.report_workflow.run(job)
            except Exception:
                logging.exception("Background report failed; routing is independent")

            finally:
                self.job_queue.task_done()

    async def stop(self):
        if self.task is not None:
            self.task.cancel()
            try:
                await self.task
            except asyncio.CancelledError:
                pass


            