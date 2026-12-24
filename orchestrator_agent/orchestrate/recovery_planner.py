import json

from config.configuration import llm_model
from llm import create_llm_client
from .state import OrchestrateGraphState, Decision


class RecoveryPlanner:
    def __init__(self):
        self.llm_client = create_llm_client()
        self.model = llm_model

    async def decide(self, state: OrchestrateGraphState) -> Decision:
        response = await self.llm_client.chat.completions.create(
            model=self.model,
            temperature=0,
            messages=[
                {
                    "role": "system",
                    "content": (
                        "你是网络运维多智能体系统中的错误恢复规划器。"
                        "当 Ops 或 Resctl 调用失败时，"
                        "根据当前状态选择下一步动作。"
                        "\n\n可选动作："
                        "\n1. retry_ops：重新调用 Ops，"
                        "沿用当前 ops_message_type。"
                        "\n2. retry_resctl：重新调用 Resctl，"
                        "执行 PLAN_PATH。"
                        "\n3. end：停止当前编排流程。"
                        "\n\n规则："
                        "\n- 如果错误来自 Ops，并且当前操作尚未完成，"
                        "优先选择 retry_ops。"
                        "\n- 如果 Ops 快照已经存在，但路径规划失败，"
                        "优先选择 retry_resctl。"
                        "\n- 如果缺少恢复所需的数据，"
                        "或者无法确定安全动作，选择 end。"
                        "\n- 不要创建其他动作。"
                        "\n- 不要输出解释性正文。"
                        "\n- 只输出一个 JSON 对象。"
                        "\n\n输出格式："
                        '{"action":"retry_ops",'
                        '"reason":"错误原因和恢复理由"}'
                    ),
                },
                {
                    "role": "user",
                    "content": json.dumps(
                        {
                            "错误信息": state.get("error"),
                            "Ops是否已初始化": state.get(
                                "ops_initialized"
                            ),
                            "是否存在Ops快照": state.get(
                                "ops_snapshot"
                            ) is not None,
                            "是否存在重新规划": state.get(
                                "assigned_services"
                            ) is not None,
                            "报告任务是否已提交": state.get(
                                "report_job_submitted"
                            ),
                            "当前Ops命令": state.get(
                                "ops_message_type"
                            ),
                            "当前Resctl命令": state.get(
                                "resctl_message_type"
                            ),
                        },
                        ensure_ascii=False,
                    ),
                },
            ],
        )

        content = response.choices[0].message.content

        text = content.strip()
        if text.startswith("```"):
            text = text.strip("`")
            if text.startswith("json"):
                text = text[4:].strip()

        result = json.loads(text)
        action = result["action"]

        if action == "retry_ops":
            ops_message_type = state.get("ops_message_type")
            if ops_message_type is None:
                raise RuntimeError("缺少可重试的 Ops 命令")

            return Decision(
                next_action="invoke_ops",
                ops_message_type=ops_message_type,
            )

        if action == "retry_resctl":
            return Decision(
                next_action="invoke_resctl",
                resctl_message_type="PLAN_PATH",
            )

        if action == "end":
            return Decision(next_action="end")

        raise ValueError(f"不支持的恢复动作: {action}")
