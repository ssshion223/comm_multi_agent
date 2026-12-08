import asyncio
from datetime import datetime
from pathlib import Path

from .state import ReportGraphState


DEFAULT_REPORT_PATH = (
    Path(__file__).resolve().parents[2]
    / "reports"
    / "oncall_report.md"
)


class ReportPersister:
    def __init__(self, report_path: Path = DEFAULT_REPORT_PATH):
        self.report_path = report_path

    async def process(self, state: ReportGraphState) -> dict:
        await asyncio.to_thread(self._write, state["report_markdown"])

        return {
            "report_persisted": True,
        }

    def _write(self, report_markdown: str):
        self.report_path.parent.mkdir(parents=True, exist_ok=True)

        timestamp = datetime.now().astimezone().isoformat(
            timespec="seconds"
        )
        section = (
            f"\n\n---\n\n"
            f"## 运维事件报告\n\n"
            f"时间：{timestamp}\n\n"
            f"{report_markdown.strip()}\n"
        )

        with self.report_path.open("a", encoding="utf-8") as report_file:
            report_file.write(section)
