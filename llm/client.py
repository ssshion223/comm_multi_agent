from openai import AsyncOpenAI
from config.configuration import llm_api_key, llm_url

def create_llm_client():
    return AsyncOpenAI(
        base_url=llm_url,
        api_key=llm_api_key
    )