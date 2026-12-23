"""The planner's model: Qwen on Alibaba Cloud Model Studio, through its OpenAI-compatible interface."""

import os
import re
from typing import Any

import httpx

from rootcause.diagnosis.planner import Completion, ModelFailure

URL = "https://dashscope.aliyuncs.com/compatible-mode/v1/chat/completions"
MODEL = "qwen4-max"  # there is no dated version of it, so what answers may change later
THINKING = 2_000  # tokens for one answer; five rounds have to fit into the budget


class Qwen:
    def __init__(self, key: str, transport: httpx.BaseTransport | None = None) -> None:
        self._http = httpx.Client(transport=transport, headers={"Authorization": f"Bearer {key}"})

    @classmethod
    def from_environment(cls) -> "Qwen":
        if not (key := os.environ.get("DASHSCOPE_API_KEY")):
            raise SystemExit("DASHSCOPE_API_KEY is not set")
        return cls(key)

    def complete(self, system: str, user: str, timeout: float, max_tokens: int) -> Completion:
        # No max_tokens: it would only cut the JSON off. The planner drops an answer that is too long.
        body: dict[str, Any] = {
            "model": MODEL,
            "messages": [{"role": "system", "content": system}, {"role": "user", "content": user}],
            "response_format": {"type": "json_object"},
            "enable_thinking": True,
            "thinking_budget": min(THINKING, max_tokens),
            "temperature": 0,
        }
        try:
            response = self._http.post(URL, json=body, timeout=timeout)
            response.raise_for_status()
            answer = response.json()
            text, tokens = answer["choices"][0]["message"]["content"], answer["usage"]["total_tokens"]
        # Without the original error: it carries the request, and with it the key.
        except httpx.HTTPStatusError as error:
            raise ModelFailure(f"HTTP {error.response.status_code} {_code(error.response)}") from None
        except (httpx.HTTPError, ValueError, KeyError, IndexError, TypeError) as error:
            raise ModelFailure(type(error).__name__) from None
        if not isinstance(text, str) or not text.strip() or type(tokens) is not int or tokens <= 0:
            raise ModelFailure("an answer without text or usage")
        return Completion(text, tokens)


def _code(response: httpx.Response) -> str:
    """Such as insufficient_quota, which no second try would help against."""
    try:
        code = response.json()["error"]["code"]
    except (ValueError, KeyError, TypeError):
        return ""
    return code if isinstance(code, str) and re.fullmatch(r"[A-Za-z_.]{1,60}", code) else ""
