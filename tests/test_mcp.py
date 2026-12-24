"""The tools over MCP, asked by the client of the official SDK. No model is involved."""

import asyncio
import json
import os
import sys
import threading
import time
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any

import pytest
from mcp import Client, MCPError
from mcp.client.stdio import StdioServerParameters
from scenes import TWO, Make, at

from eval.cases import LIMIT
from eval.runner import TracedToolbox
from eval.samples import Sample
from rootcause import mcp_server
from rootcause.contracts.base import Budget
from rootcause.diagnosis.engine import STRATEGIES
from rootcause.tools.budget import BudgetMeter
from rootcause.tools.registry import TOOLS
from rootcause.tools.replay import ReplayBackend
from rootcause.tools.toolbox import Observation

ALL = Budget(calls=20, heavy_calls=2, tokens=0, wall_ms=60_000)
INCIDENT_WINDOW = {"start": at(30).isoformat(), "end": at(60).isoformat()}


class Watched(ReplayBackend):
    """Counts what really reaches the data, and how much of it at the same time."""

    def __init__(self, sample: Sample, pause: float = 0) -> None:
        super().__init__(sample.snapshot)
        self.asked: list[str] = []
        self.together = self.most = 0
        self._pause = pause
        self._count = threading.Lock()

    def run(self, tool: str, args: Any, timeout: float) -> Observation:
        with self._count:
            self.asked.append(tool)
            self.together += 1
            self.most = max(self.most, self.together)
        try:
            time.sleep(self._pause)
            return super().run(tool, args, timeout)
        finally:
            with self._count:
                self.together -= 1


def box(sample: Sample, backend: ReplayBackend, budget: Budget = ALL) -> TracedToolbox:
    incident = sample.snapshot.incident
    return TracedToolbox(
        run_id="r",
        scope=sample.snapshot.scope,
        window=incident.window,
        baseline=incident.baseline,
        budget=BudgetMeter(budget),
        backend=backend,
    )


def talk[T](
    sample: Sample,
    tools: TracedToolbox,
    conversation: Callable[[Client], Awaitable[T]],
    diagnose: mcp_server.Diagnose = STRATEGIES["search"],
) -> T:
    async def connected() -> T:
        async with Client(mcp_server.build(sample.snapshot.incident, tools, diagnose)) as client:
            return await conversation(client)

    return asyncio.run(connected())


def test_every_tool_is_offered_as_read_only_and_explained(make: Make) -> None:
    sample = make("worker_down")

    async def look(client: Client) -> Any:
        return (await client.list_tools()).tools

    listed = talk(sample, box(sample, Watched(sample)), look)
    assert {tool.name for tool in listed} == {*TOOLS, "get_incident", "diagnose_incident"}
    assert set(mcp_server.ABOUT) == set(TOOLS)
    for tool in listed:
        assert tool.description and tool.annotations.read_only_hint and not tool.annotations.destructive_hint
        assert tool.input_schema["additionalProperties"] is False
    # What a client loads into its context before it has asked anything.
    assert sum(len(json.dumps(tool.model_dump(mode="json"))) for tool in listed) < 16_000


def test_an_answer_comes_with_its_evidence_and_what_is_left(make: Make) -> None:
    sample = make("worker_down")

    async def ask(client: Client) -> Any:
        about = await client.call_tool("get_incident")
        video = about.structured_content["incident"]["subject"]["video_id"]
        return about, await client.call_tool("get_video_state", {"video_id": video})

    about, answer = talk(sample, box(sample, Watched(sample)), ask)
    assert about.structured_content["budget_left"]["calls"] == 20  # looking at the incident is free
    found = answer.structured_content
    assert not answer.is_error and found["result"]["ok"] and found["result"]["data"]["status"] == "PUBLISHED"
    assert [e["evidence_id"] for e in found["evidence"]] == found["result"]["evidence_ids"]
    assert found["budget_left"]["calls"] == 19
    assert json.loads(answer.content[0].text) == found  # for clients that only read text


@pytest.mark.parametrize(
    ("tool", "args", "code"),
    [
        ("get_video_state", {"video_id": "77"}, "E_SCOPE_DENIED"),
        ("check_inbox_membership", {"viewer_id": "77", "video_id": "3"}, "E_SCOPE_DENIED"),
        ("check_follow_relation", {"viewer_id": "1", "author_id": "77"}, "E_SCOPE_DENIED"),
        ("get_like_consistency", {"video_id": "3", "viewer_id": "77"}, "E_SCOPE_DENIED"),
        (
            "loki_query_range",
            {
                "service": "streamhub-api",
                "window": {"start": at(-600).isoformat(), "end": at(60).isoformat()},
            },
            "E_SCOPE_DENIED",
        ),
        ("mysql_table_indexes", {"table": "mysql.user"}, "E_UNKNOWN_TARGET"),
        ("kafka_group_describe", {"group": "someone-else"}, "E_UNKNOWN_TARGET"),
        ("mysql_explain", {"digest_id": "SELECT * FROM user"}, "E_QUERY_REJECTED"),
        ("get_video_state", {"video_id": "3", "sql": "DROP TABLE video"}, "E_QUERY_REJECTED"),
        ("get_video_state", {"video_id": 3}, "E_QUERY_REJECTED"),
        ("get_video_state", {}, "E_QUERY_REJECTED"),
        ("DROP TABLE video", {}, "E_QUERY_REJECTED"),
    ],
)
def test_what_is_not_allowed_never_reaches_the_data(
    make: Make, tool: str, args: dict[str, Any], code: str
) -> None:
    sample = make("worker_down")
    backend = Watched(sample)
    tools = box(sample, backend)

    async def ask(client: Client) -> Any:
        return await client.call_tool(tool, args)

    answer = talk(sample, tools, ask)
    assert answer.is_error and answer.structured_content["result"]["error"]["code"] == code
    assert backend.asked == [] and tools.budget.left().calls == 20
    said = answer.content[0].text
    assert "DROP" not in said and "77" not in said and "mysql.user" not in said  # nothing is repeated


@pytest.mark.parametrize("tool", ["get_incident", "diagnose_incident"])
def test_no_other_incident_can_be_named(make: Make, tool: str) -> None:
    sample = make("worker_down")
    backend = Watched(sample)

    async def ask(client: Client) -> Any:
        return await client.call_tool(tool, {"viewer_id": "77"})

    answer = talk(sample, box(sample, backend), ask)
    assert answer.is_error and backend.asked == [] and "77" not in answer.content[0].text


def test_the_diagnosis_reports_the_same_as_without_mcp(make: Make) -> None:
    sample = make(TWO)

    async def ask(client: Client) -> Any:
        return await client.call_tool("diagnose_incident")

    backend = Watched(sample)
    answer = talk(sample, box(sample, backend, LIMIT.model_copy(update={"tokens": 0})), ask)
    plain = STRATEGIES["search"](sample.snapshot.incident, box(sample, ReplayBackend(sample.snapshot)))
    found = answer.structured_content["report"]
    assert [cause["type"] for cause in found["root_causes"]] == [c.type for c in plain.root_causes]
    assert len(found["root_causes"]) == 2 and found["cost"]["calls"] == len(backend.asked)
    cited = {i for cause in found["root_causes"] for i in cause["evidence_ids"]}
    assert cited and cited <= {e["evidence_id"] for e in answer.structured_content["evidence"]}


def test_the_diagnosis_and_the_single_tools_share_one_budget(make: Make) -> None:
    sample = make("missing_index")
    backend = Watched(sample)

    async def ask(client: Client) -> Any:
        for _ in range(12):
            await client.call_tool("get_video_state", {"video_id": "3"})
        told = await client.call_tool("diagnose_incident")
        for _ in range(20):
            last = await client.call_tool("get_video_state", {"video_id": "3"})
        return told.structured_content["report"], last

    report, last = talk(sample, box(sample, backend), ask)
    assert len(backend.asked) == 20
    # Too little was left for the rules, and the report says so instead of guessing.
    assert [reason["kind"] for reason in report["escalation_reasons"]] == ["budget_insufficient"]
    assert last.structured_content["result"]["error"]["code"] == "E_BUDGET_EXCEEDED"


def test_many_questions_at_once_are_answered_one_by_one(make: Make) -> None:
    sample = make("worker_down")
    backend = Watched(sample, pause=0.005)
    tools = box(sample, backend)

    async def ask(client: Client) -> Any:
        some = [client.call_tool("get_video_state", {"video_id": "3"}) for _ in range(30)]
        return await asyncio.gather(*some)

    answers = talk(sample, tools, ask)
    assert backend.most == 1 and len(backend.asked) == 20
    assert sum(answer.is_error for answer in answers) == 10


def test_a_failure_inside_is_not_told_to_the_client(make: Make) -> None:
    sample = make("worker_down")

    def broken(*_: Any) -> Any:
        raise RuntimeError("hunter2 at 10.0.0.5")

    async def ask(client: Client) -> Any:
        with pytest.raises(MCPError) as caught:
            await client.call_tool("diagnose_incident")
        after = await client.call_tool("get_incident")  # and the server goes on
        return str(caught.value), after

    told, after = talk(sample, box(sample, Watched(sample)), ask, broken)
    assert "hunter2" not in told and not after.is_error


# ---- as a process ----


def command(*args: str, **env: str) -> StdioServerParameters:
    root = str(Path(__file__).parents[1])
    return StdioServerParameters(
        command=sys.executable, args=["-m", "rootcause", *args, "--mcp"], cwd=root, env={**os.environ, **env}
    )


def test_a_recording_can_be_served_to_a_client(make: Make, tmp_path: Path) -> None:
    sample = make("worker_down")
    folder = next(tmp_path.rglob("manifest.json")).parent

    async def ask() -> Any:
        async with Client(command("replay", str(folder), "--calls", "15")) as client:
            about = await client.call_tool("get_incident")
            denied = await client.call_tool("get_video_state", {"video_id": "77"})
            return about.structured_content, denied, await client.call_tool("diagnose_incident")

    about, denied, told = asyncio.run(ask())
    assert about["incident"]["incident_id"] == sample.snapshot.incident.incident_id
    assert about["budget_left"]["calls"] == 15 and denied.is_error
    [cause] = told.structured_content["report"]["root_causes"]
    assert (cause["type"], cause["target"]) in sample.truth.causes
