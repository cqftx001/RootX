"""The adapter against a fake service. The real one is only called by ``python -m eval compare model``."""

import json
from collections.abc import Callable

import httpx
import pytest

from rootcause.diagnosis.planner import Completion, ModelFailure
from rootcause.diagnosis.qwen import MODEL, Qwen

ANSWER = {"choices": [{"message": {"content": "{}"}}], "usage": {"total_tokens": 7}}


def ask(answer: Callable[[httpx.Request], httpx.Response]) -> Completion:
    return Qwen("secret", httpx.MockTransport(answer)).complete("rules", "question", 5, 900)


def test_a_question_and_its_answer() -> None:
    seen: list[httpx.Request] = []

    def answer(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(200, json=ANSWER)

    assert ask(answer) == Completion("{}", 7)
    body = json.loads(seen[0].content)
    assert seen[0].headers["Authorization"] == "Bearer secret"
    assert body["model"] == MODEL and body["thinking_budget"] == 900
    assert [m["content"] for m in body["messages"]] == ["rules", "question"]


@pytest.mark.parametrize(
    "response",
    [
        httpx.Response(429, json={"error": {"message": "slow down"}}),
        httpx.Response(200, text="<html>"),
        httpx.Response(200, json={"choices": []}),
        httpx.Response(200, json=[]),
        httpx.Response(200, json=ANSWER | {"usage": None}),
        httpx.Response(200, json=ANSWER | {"usage": {"total_tokens": -5}}),
        httpx.Response(200, json=ANSWER | {"choices": [{"message": {"content": None}}]}),
        httpx.Response(200, json=ANSWER | {"choices": [{"message": {"content": " "}}]}),
        httpx.Response(401, json={"error": {"code": "secret-1"}}),
    ],
)
def test_anything_else_is_a_failure(response: httpx.Response) -> None:
    with pytest.raises(ModelFailure) as failure:
        ask(lambda _: response)
    assert "secret" not in str(failure.value) and failure.value.__cause__ is None


def test_a_refusal_says_why() -> None:
    with pytest.raises(ModelFailure, match="HTTP 403 insufficient_quota"):
        ask(lambda _: httpx.Response(403, json={"error": {"code": "insufficient_quota"}}))


def test_no_answer_in_time() -> None:
    def late(request: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout("late", request=request)

    with pytest.raises(ModelFailure, match="ReadTimeout"):
        ask(late)
