"""Model backends a worker can host.

* ``stub``: deterministic generation and classification with configurable per-token latency, so the
  gateway can be load-tested and canary-tested without GPUs.
* ``openai``: any OpenAI-compatible endpoint through the OpenAI SDK (vLLM, Ollama, Groq, Azure
  OpenAI with a compatible base URL), streaming tokens as they arrive.
"""

from __future__ import annotations

import asyncio
import os
from collections.abc import AsyncIterator

POSITIVE = {"good", "great", "excellent", "love", "happy", "fast", "amazing", "best", "helpful", "nice"}
NEGATIVE = {"bad", "terrible", "awful", "hate", "slow", "worst", "broken", "sad", "poor", "angry"}


def count_tokens(text: str) -> int:
    return len(text.split())


class StubBackend:
    name = "stub"

    def __init__(self, token_latency_ms: float = 0.0):
        self.token_latency_s = token_latency_ms / 1000

    async def generate(self, text: str, max_tokens: int) -> AsyncIterator[str]:
        words = text.split() or ["..."]
        prefix = ["Echo:"]
        tokens = (prefix + words[::-1])[: max(1, max_tokens)]
        for tok in tokens:
            if self.token_latency_s:
                await asyncio.sleep(self.token_latency_s)
            yield tok + " "

    async def classify(self, text: str) -> str:
        words = {w.strip(".,!?").lower() for w in text.split()}
        score = len(words & POSITIVE) - len(words & NEGATIVE)
        label = "positive" if score > 0 else "negative" if score < 0 else "neutral"
        return f"{label} {score}"


class OpenAIBackend(StubBackend):
    name = "openai"

    def __init__(self) -> None:
        super().__init__()
        from openai import AsyncOpenAI

        self.model = os.environ["LLM_MODEL"]
        self.client = AsyncOpenAI(
            base_url=os.environ["LLM_BASE_URL"], api_key=os.environ.get("LLM_API_KEY", "none")
        )

    async def generate(self, text: str, max_tokens: int) -> AsyncIterator[str]:
        stream = await self.client.chat.completions.create(
            model=self.model,
            messages=[{"role": "user", "content": text}],
            max_tokens=max_tokens,
            stream=True,
        )
        async for event in stream:
            if event.choices and event.choices[0].delta.content:
                yield event.choices[0].delta.content


def load_backend() -> StubBackend:
    kind = os.environ.get("MODEL_BACKEND", "stub")
    if kind == "openai":
        return OpenAIBackend()
    return StubBackend(token_latency_ms=float(os.environ.get("TOKEN_LATENCY_MS", "0")))
