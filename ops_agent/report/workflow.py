from langgraph.graph import END, START, StateGraph

from ops_agent.data_class import OpsReportJob

from .context_builder import ReportContextBuilder
from .report_generator import ReportGenerator
from .report_persister import ReportPersister
from .skill_selector import ReportSkillSelector
from .state import ReportGraphState


class ReportWorkflow:
    def __init__(self):
        self.skill_selector = ReportSkillSelector()
        self.context_builder = ReportContextBuilder()
        self.report_generator = ReportGenerator()
        self.report_persister = ReportPersister()
        self.graph = self._build_graph()

    async def _select_report_skill(self, state: ReportGraphState):
        return await self.skill_selector.process(state)

    async def _build_report_context(self, state: ReportGraphState):
        return await self.context_builder.process(state)

    async def _generate_report(self, state: ReportGraphState):
        return await self.report_generator.process(state)

    async def _persist_report(self, state: ReportGraphState):
        return await self.report_persister.process(state)

    def _build_graph(self):
        builder = StateGraph(ReportGraphState)
        builder.add_node(
            "SELECT_REPORT_SKILL",
            self._select_report_skill,
        )
        builder.add_node(
            "BUILD_REPORT_CONTEXT",
            self._build_report_context,
        )
        builder.add_node(
            "GENERATE_REPORT",
            self._generate_report,
        )
        builder.add_node(
            "PERSIST_REPORT",
            self._persist_report,
        )
        builder.add_edge(START, "SELECT_REPORT_SKILL")
        builder.add_edge("SELECT_REPORT_SKILL", "BUILD_REPORT_CONTEXT")
        builder.add_edge("BUILD_REPORT_CONTEXT", "GENERATE_REPORT")
        builder.add_edge("GENERATE_REPORT", "PERSIST_REPORT")
        builder.add_edge("PERSIST_REPORT", END)
        return builder.compile()

    async def run(self, job: OpsReportJob):
        return await self.graph.ainvoke({
            "report_kind": "incident",
            "events": job.events,
            "assigned_services": job.assigned_services,
        })
