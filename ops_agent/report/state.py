from typing import TypedDict

class ReportGraphState(TypedDict, total=False):
    report_skill_selected: bool = False,
    report_context_built: bool = False,
    report_generated: bool = False,
    report_persisted: bool = False,
    error: str | None = None