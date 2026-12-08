from typing import TypedDict, Literal


class ReportGraphState(TypedDict, total=False):
    report_kind: str
    report_skill: dict
    events: list[dict]
    assigned_services: list[str] | None
    report_context: dict
    report_markdown: str
    report_skill_selected: bool
    report_context_built: bool
    report_generated: bool
    report_persisted: bool
