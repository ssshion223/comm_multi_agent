from .state import ReportGraphState
from langgraph.graph import START, END, StateGraph

class ReportWorkflow:
    def __init__(self):
        self.graph = self._build_graph()

    def _select_report_skill(self):
        try:
            pass
        except Exception:
            pass

    def _build_report_context(self):
        try:
            pass
        except Exception:
            pass

    def _generate_report(self):
        try:
            pass
        except Exception:
            pass

    def _persist_report(self):
        try:
            pass
        except Exception:
            pass

    def _build_graph(self):
        builder = StateGraph(ReportGraphState)
        builder.add_node("SELECT_REPORT_SKILL", self._select_report_skill)
        builder.add_node("BUILD_REPORT_CONTEXT", self._build_report_context)
        builder.add_node("GENERATE_REPORT", self._generate_report)
        builder.add_node("PERSIST_REPORT", self._persist_report)
        builder.add_edge(START, "SELECT_REPORT_SKILL")
        builder.add_edge("SELECT_REPORT_SKILL", "BUILD_REPORT_CONTEXT")
        builder.add_edge("BUILD_REPORT_CONTEXT", "GENERATE_REPORT")
        builder.add_edge("GENERATE_REPORT", "PERSIST_REPORT")
        builder.add_edge("PERSIST_REPORT", END)
        return builder.compile()


