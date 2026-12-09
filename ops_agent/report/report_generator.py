import json

from llm import create_llm_client
from config.configuration import llm_model

from .state import ReportGraphState


class ReportGenerator:
    def __init__(self):
        self.llm_client = create_llm_client()
        self.model = llm_model

    async def process(self, state: ReportGraphState) -> dict:
        response = await self.llm_client.chat.completions.create(
            model=self.model,
            temperature=0,
            max_tokens=80,
            messages=[
                {
                    "role": "system",
                    "content": state["report_skill"]["prompt"],
                },
                {
                    "role": "user",
                    "content": json.dumps(
                        state["report_context"],
                        ensure_ascii=False,
                    ),
                },
            ],
            extra_body={
                "chat_template_kwargs": {
                    "enable_thinking": False,
                },
            },
        )

        return {
            "report_markdown": response.choices[0].message.content,
            "report_generated": True,
        }
