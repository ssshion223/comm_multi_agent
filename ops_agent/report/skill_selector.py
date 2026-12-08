from .state import ReportGraphState


INCIDENT_REPORT_SKILL = {
    "name": "incident_report",
    "prompt": (
        "你是网络运维报告生成器。"
        "根据输入生成一句非常简短的中文运维摘要。"
        "只允许使用输入中的时间、事件类型、链路或节点对象，"
        "以及重新分配路径的业务列表。"
        "不要描述 QoS 参数，不要推断调整前后数值，"
        "不要补充输入中不存在的信息。"
        "如果没有重新分配路径的业务，写“未重新规划路径”。"
        "事件列表必须包含输入中的全部事件，格式为"
        "“事件类型(对象)”，多个事件之间用顿号分隔。"
        "重新分配路径的业务列表必须逐项完整保留，不得省略、合并或改写业务 ID。"
        "只按以下格式输出一句话："
        "“在{时间}，发生了{全部事件}，"
        "已为{重新分配路径的业务}重新规划路径。”"
        "不要输出标题、列表或其他内容，不超过 80 个中文字符。"
    ),
}


REPORT_SKILLS = {
    "incident": INCIDENT_REPORT_SKILL,
}


class ReportSkillSelector:
    async def process(self, state: ReportGraphState) -> dict:
        return {
            "report_skill": REPORT_SKILLS[state["report_kind"]],
            "report_skill_selected": True,
        }
