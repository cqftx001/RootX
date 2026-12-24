"""``python -m rootcause``: what goes in, what comes out, and what is refused."""

import json
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from pydantic import ValidationError
from scenes import FANOUT, TWO, Make, at, statements

from eval.cases import LIMIT
from rootcause import cli, mcp_server
from rootcause.config import ReadOnlySettings
from rootcause.contracts.base import ErrorCode, TimeWindow
from rootcause.contracts.diagnosis import RootCauseReport
from rootcause.contracts.snapshot import SnapshotReading
from rootcause.diagnosis import facts, fixed, likes
from rootcause.diagnosis.engine import STRATEGIES
from rootcause.diagnosis.table import RULES, RULES_HASH, RuleTable
from rootcause.diagnosis.verify import judge_named
from rootcause.tools import models as m
from rootcause.tools.budget import BudgetMeter
from rootcause.tools.errors import ToolFailure
from rootcause.tools.history import KEEP, BusyError, StatementHistory, watch
from rootcause.tools.live import LiveBackend
from rootcause.tools.replay import ReplayBackend
from rootcause.tools.toolbox import Observation, Toolbox

NOW = datetime(2026, 12, 23, 10, 0, 3, tzinfo=UTC)
SECRET = "hunter2-of-the-lab"


@pytest.fixture
def folder(make: Make, tmp_path: Path) -> Callable[..., str]:
    """Records a scenario and returns where."""

    def build(scenario: str, **changes: Any) -> str:
        make(scenario, **changes)
        return str(next(tmp_path.rglob("manifest.json")).parent)

    return build


@pytest.fixture
def connected(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    values = {
        "MYSQL_HOST": "127.0.0.1",
        "MYSQL_PORT": "1",
        "MYSQL_USER": "u",
        "MYSQL_PASSWORD": SECRET,
        "REDIS_HOST": "127.0.0.1",
        "REDIS_PORT": "1",
        "REDIS_USER": "u",
        "REDIS_PASSWORD": SECRET,
        "KAFKA_BOOTSTRAP": "127.0.0.1:1",
        "PROMETHEUS_URL": "http://127.0.0.1:1",
        "TIMEOUT_SECONDS": "1",
    }
    for name, value in values.items():
        monkeypatch.setenv(f"ROOTCAUSE_{name}", value)


# ---- a recorded incident ----


@pytest.mark.parametrize("scenario", FANOUT)
@pytest.mark.parametrize("strategy", STRATEGIES)
def test_every_strategy_names_a_single_cause(
    folder: Callable[..., str], capsys: pytest.CaptureFixture[str], scenario: str, strategy: str
) -> None:
    assert cli.main(["replay", folder(scenario), "--strategy", strategy, "--json"]) == 0
    printed = json.loads(capsys.readouterr().out)
    assert printed["strategy"] == strategy and printed["rules_sha256"] == RULES_HASH
    report = RootCauseReport.model_validate(printed["report"])
    known = {e["evidence_id"] for e in printed["evidence"]}
    assert report.verdict == "fault" and set(report.root_causes[0].evidence_ids) <= known


def test_the_text_shows_the_evidence_for_the_cause(
    folder: Callable[..., str], capsys: pytest.CaptureFixture[str]
) -> None:
    assert cli.main(["replay", folder("missing_index")]) == 0
    text = capsys.readouterr().out
    assert text.startswith("结论：故障\n")
    assert "mysql.missing_index（user_follow.idx_followers），置信度高" in text
    # The same statement, before and during: this is what the cause rests on.
    assert "500 per run by SELECT `follower_id`" in text and "400000 per run by SELECT `follower_id`" in text
    ruled_out = text[text.index("已排除") :]
    assert "produce_rate of video.published: 5 -> 5" in ruled_out and "次查询" in ruled_out


def test_a_source_can_be_taken_away(folder: Callable[..., str], capsys: pytest.CaptureFixture[str]) -> None:
    path = folder("missing_index")
    assert cli.main(["replay", path, "--without", "mysql"]) == 0
    text = capsys.readouterr().out
    assert text.startswith("结论：判定不了\n") and "数据源 mysql 不可用" in text
    assert cli.main(["replay", path, "--calls", "3"]) == 0
    assert "代价：3 次查询" in capsys.readouterr().out


def test_no_recording_no_report(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    assert cli.main(["replay", str(tmp_path)]) == 1
    assert "incomplete recording" in capsys.readouterr().err


# ---- the running system ----


@pytest.mark.usefixtures("connected")
@pytest.mark.parametrize("symptom", ["like_gap", "feed_missing"])
def test_when_nothing_answers_the_report_says_so(symptom: str, capsys: pytest.CaptureFixture[str]) -> None:
    ids = ["--video", "3", "--viewer", "1", "--author", "2"]
    assert cli.main(["diagnose", symptom, *ids]) == 0
    printed = capsys.readouterr()
    assert printed.out.startswith("结论：判定不了\n") and "mysql" in printed.out
    assert SECRET not in printed.out + printed.err


@pytest.mark.usefixtures("connected")
@pytest.mark.parametrize(
    ("arguments", "why"),
    [
        (["feed_missing", "--video", "3"], "also needs --viewer, --author"),
        (["like_gap"], "also needs --video"),
        (["like_gap", "--video", "3; DROP TABLE x"], "not a valid value: video"),
        (["like_gap", "--video", "3", "--since", "5s"], "--since"),
        (["like_gap", "--video", "3", "--since", "2h"], "--since"),
        (["like_gap", "--video", "3", "--baseline", "1h"], "--baseline"),
    ],
)
def test_what_cannot_be_traced_is_refused(
    arguments: list[str], why: str, capsys: pytest.CaptureFixture[str]
) -> None:
    assert cli.main(["diagnose", *arguments]) == 1
    assert why in capsys.readouterr().err


@pytest.mark.usefixtures("connected")
@pytest.mark.parametrize("text", ["2026-12-23T10:00:00", "yesterday", "5", "m5"])
def test_a_time_needs_a_zone_or_a_unit(text: str) -> None:
    with pytest.raises(SystemExit) as usage:
        cli.main(["diagnose", "like_gap", "--video", "3", "--since", text])
    assert usage.value.code == 2


@pytest.mark.usefixtures("connected")
def test_wrong_settings_are_named_and_not_shown(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("ROOTCAUSE_MYSQL_PORT", SECRET)
    monkeypatch.delenv("ROOTCAUSE_REDIS_USER")
    assert cli.main(["diagnose", "like_gap", "--video", "3"]) == 1
    error = capsys.readouterr().err
    assert "ROOTCAUSE_MYSQL_PORT, ROOTCAUSE_REDIS_USER" in error and SECRET not in error


def test_the_incident_ends_where_the_metrics_do() -> None:
    end = NOW - timedelta(seconds=3)  # those of 10:00:03 may not be in yet, those of 10:00:00 are
    baseline, window = cli.windows(timedelta(minutes=2), None, NOW)
    assert window == TimeWindow(start=NOW - timedelta(minutes=2), end=end)
    assert baseline.end == window.start and baseline.end - baseline.start == window.end - window.start
    began = datetime.fromisoformat("2026-12-23T17:59:00+08:00")
    baseline, window = cli.windows(cli.since(began.isoformat()), timedelta(seconds=30), NOW)
    assert window.start == began and baseline.end - baseline.start == timedelta(seconds=30)


# ---- what MySQL forgets ----


def seen(seconds: float, pages: int, rows: int) -> Observation:
    found = statements(seconds, pages, rows)
    return Observation(m.DigestList.model_validate(found.data), found.observed_at, found.available_at)


def test_a_history_tells_what_a_query_cost_in_a_window(tmp_path: Path) -> None:
    file = tmp_path / "history.jsonl"
    history = StatementHistory(file)
    window = TimeWindow(start=at(30), end=at(60))
    asked = m.TopDigestsArgs(limit=20, window=window)
    settings = ReadOnlySettings.model_construct(statement_history=file)
    for readings in ([], [statements(29, 200, 100_000)]):
        for one in readings:
            history.add(one)
        with pytest.raises(ToolFailure) as failure:
            LiveBackend(settings).run("mysql_top_digests", asked, 1)
        # MySQL is not down, it just cannot know.
        assert failure.value.code is ErrorCode.SOURCE_UNAVAILABLE and failure.value.no_data
    history.add(statements(59, 300, 40_100_000))
    answer = LiveBackend(settings).run("mysql_top_digests", asked, 1)
    page = answer.data.digests[0]
    assert (page.executions, page.rows_examined) == (100, 40_000_000)
    assert answer.data.covers == TimeWindow(start=at(29), end=at(59)) and answer.observed_at == at(59)


def test_a_history_forgets_what_is_too_old(tmp_path: Path) -> None:
    history = StatementHistory(tmp_path / "history.jsonl")
    for seconds in (0, 15, KEEP.total_seconds() + 10):
        history.add(statements(seconds, 1, 1))
    assert [r.observed_at for r in history.readings()] == [at(15), at(KEEP.total_seconds() + 10)]
    assert [f.name for f in tmp_path.iterdir()] == ["history.jsonl"]  # no draft is left


def test_a_damaged_history_is_a_missing_source(tmp_path: Path) -> None:
    file = tmp_path / "history.jsonl"
    good = statements(0, 1, 1)
    other = good.model_copy(update={"tool": "change_log"})
    hollow = good.model_copy(update={"data": {"digests": [{"digest_id": "x"}]}})
    for line in ("{}", good.model_dump_json()[:-9], other.model_dump_json(), hollow.model_dump_json()):
        file.write_text(f"{line}\n")
        with pytest.raises(ToolFailure, match="damaged"):
            StatementHistory(file).readings()


def test_a_reading_that_failed_is_not_replaced_by_an_older_one(tmp_path: Path) -> None:
    """The totals of 0 and 30 say nothing about what ran from 25 to 45."""
    history = StatementHistory(tmp_path / "h.jsonl")
    missed = SnapshotReading(
        tool="mysql_top_digests",
        args={"limit": 20},
        observed_at=at(15),
        available_at=at(20),
        error=ErrorCode.TIMEOUT,
        message="mysql timed out",
    )
    # The question failed at 20, but it was asked at 15: a window from 17 is not told from the reading at 0.
    asked = m.TopDigestsArgs(limit=20, window=TimeWindow(start=at(17), end=at(45)))
    for one in (statements(0, 1, 1), missed, statements(30, 2, 2)):
        history.add(one)
    with pytest.raises(ToolFailure, match="timed out"):
        history.window(asked)
    # Nobody read at 15, because nothing ran: the edge is too far from what is known.
    gap = StatementHistory(tmp_path / "gap.jsonl")
    for one in (statements(0, 1, 1), statements(30, 2, 2)):
        gap.add(one)
    with pytest.raises(ToolFailure, match="too old"):
        gap.window(asked.model_copy(update={"window": TimeWindow(start=at(25), end=at(45))}))


def test_a_failure_in_the_history_does_not_stop_questions_to_mysql(make: Make, tmp_path: Path) -> None:
    """MySQL timed out while the baseline was read. By now it answers again."""
    sample = make("missing_index")
    file = tmp_path / "h.jsonl"
    file.write_text("{}\n")

    class Recovered(ReplayBackend):
        def run(self, tool: str, args: Any, timeout: float) -> Observation:
            if tool == "mysql_top_digests" and args.window:
                return StatementHistory(file).window(args)
            return super().run(tool, args, timeout)

    incident = sample.snapshot.incident
    tools = Toolbox(
        run_id="t",
        scope=sample.snapshot.scope,
        window=incident.window,
        baseline=incident.baseline,
        budget=BudgetMeter(LIMIT),
        backend=Recovered(sample.snapshot),
    )
    report = STRATEGIES["search"](incident, tools)
    assert report.verdict == "unknown"
    assert "user_follow: missing idx_followers" in {e.summary for e in tools.evidence.values()}
    assert not any("mysql 不可用" in text for text in report.unknowns)


def test_only_one_writes_a_history(tmp_path: Path) -> None:
    file = tmp_path / "h.jsonl"
    with StatementHistory(file).only_writer(), pytest.raises(BusyError):
        watch(LiveBackend(ReadOnlySettings.model_construct()), StatementHistory(file), print, rounds=1)


def test_watching_survives_an_outage(tmp_path: Path) -> None:
    answers: list[Any] = [
        seen(0, 1, 1),
        ToolFailure(ErrorCode.TIMEOUT, "mysql timed out"),
        seen(30, 2, 2),
    ]

    class Flaky:
        source, snapshot_id = "live", None

        def now(self) -> datetime:
            return at(15 if len(answers) == 2 else 20)

        def run(self, tool: str, args: Any, timeout: float) -> Observation:
            answer = answers.pop(0)
            if isinstance(answer, ToolFailure):
                raise answer
            return answer

    history, told, waits = StatementHistory(tmp_path / "deep" / "h.jsonl"), [], []
    watch(Flaky(), history, told.append, rounds=3, sleep=waits.append)
    assert [(r.observed_at, r.error) for r in history.readings()] == [
        (at(0), None),
        (at(15), ErrorCode.TIMEOUT),  # when it was asked, not when it gave up
        (at(30), None),
    ]
    assert len(told) == 1 and "mysql timed out" in told[0]
    assert len(waits) == 2 and all(0 < wait <= 15 for wait in waits)


# ---- the rule table ----


def test_every_name_in_the_table_means_something() -> None:
    for path, names in ((RULES.feed_missing, facts), (RULES.like_gap, likes)):
        for cause in path.causes:
            for name in (*cause.needs, *cause.distinguishes, *cause.refuted_by):
                assert callable(judge_named(name, names))
    for wrong in ("typo", "follower_page", "GROUP"):  # nothing, something else that is there, a constant
        with pytest.raises(ValueError, match=f"no finding '{wrong}'"):
            judge_named(f"not {wrong}", facts)


def test_a_table_that_contradicts_itself_does_not_load() -> None:
    table = RULES.model_dump()
    feed, likes_ = table["feed_missing"], table["like_gap"]
    for broken in (
        {"feed_missing": feed | {"causes": [*feed["causes"], feed["causes"][0]]}},
        {"feed_missing": feed | {"causes": feed["causes"][1:]}},  # a step leads to the one left out
        {"like_gap": likes_ | {"steps": feed["steps"]}},  # nobody would follow them
    ):
        with pytest.raises(ValidationError):
            RuleTable.model_validate(table | broken)


def test_the_fixed_order_leaves_nothing_out(make: Make) -> None:
    assert len(fixed.ORDER) == 8


def test_the_rules_can_be_shown(capsys: pytest.CaptureFixture[str]) -> None:
    assert cli.main(["rules"]) == 0
    text = capsys.readouterr().out
    assert RULES_HASH in text and "feed_missing：4 种根因\n  4 个分支" in text


def test_the_text_says_why_the_rules_were_not_enough(
    folder: Callable[..., str], capsys: pytest.CaptureFixture[str]
) -> None:
    path = folder(TWO)
    assert cli.main(["replay", path]) == 0
    text = capsys.readouterr().out
    assert text.count("置信度") == 2
    assert "规则没有定论，继续搜索的原因：规则确认了 kafka.consumer_down" in text
    assert cli.main(["replay", path, "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["report"]["route"] == "search"


def test_a_report_takes_two_minutes_at_most(
    folder: Callable[..., str], monkeypatch: pytest.MonkeyPatch
) -> None:
    limits = []

    class Meter(cli.BudgetMeter):
        def __init__(self, limit: Any) -> None:
            limits.append(limit.wall_ms)
            super().__init__(limit)

    monkeypatch.setattr(cli, "BudgetMeter", Meter)
    assert cli.main(["replay", folder("worker_down")]) == 0
    assert limits == [120_000]


def test_a_spent_budget_does_not_hide_a_missing_source(
    folder: Callable[..., str], capsys: pytest.CaptureFixture[str]
) -> None:
    where = folder("worker_down")
    assert cli.main(["replay", where, "--calls", "3", "--without", "redis", "--json"]) == 0
    report = json.loads(capsys.readouterr().out)["report"]
    [reason] = report["escalation_reasons"]
    assert reason["kind"] == "budget_insufficient" and "mysql+redis" in reason["missing_sources"]
    assert "次数已经用完" in report["unknown_reason"] and "缺少数据：mysql+redis" in report["unknown_reason"]
    assert set(reason["evidence_ids"]) <= set(report["finding_evidence_ids"])


def test_without_a_reason_from_the_rules_a_spent_budget_is_named(
    folder: Callable[..., str], capsys: pytest.CaptureFixture[str]
) -> None:
    where = folder("worker_down")
    assert cli.main(["replay", where, "--calls", "3", "--strategy", "fixed", "--json"]) == 0
    assert "次数已经用完" in json.loads(capsys.readouterr().out)["report"]["unknown_reason"]


def test_mcp_and_a_report_exclude_each_other(folder: Callable[..., str]) -> None:
    with pytest.raises(SystemExit):
        cli.main(["replay", folder("worker_down"), "--mcp", "--json"])


def test_a_client_gets_the_strategy_that_was_chosen(
    folder: Callable[..., str], monkeypatch: pytest.MonkeyPatch
) -> None:
    served = []
    monkeypatch.setattr(mcp_server, "serve", lambda incident, tools, diagnose: served.append(diagnose))
    assert cli.main(["replay", folder("worker_down"), "--mcp", "--strategy", "fixed"]) == 0
    assert served == [STRATEGIES["fixed"]]
