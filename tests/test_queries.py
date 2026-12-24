"""Which statement became slow, in which table, and what an index for it begins with."""

from dataclasses import replace
from typing import Any

import pytest
from scenes import PAGE, Make, at, plan, reading, scene

from eval import reference
from eval.facts import Needs, needs
from eval.oracle import judge
from eval.queries import measure
from eval.runner import run
from eval.samples import Sample
from rootcause.contracts.diagnosis import SlowQuery
from rootcause.contracts.snapshot import SnapshotReading
from rootcause.diagnosis.engine import STRATEGIES
from rootcause.diagnosis.queries import Lookup, lookup
from rootcause.render import as_text

FOLLOWERS = "SELECT `follower_id` FROM `user_follow` WHERE `followee_id` = ? AND `follower_id` > ?"
VIDEOS = (
    "SELECT `id` FROM `video_info` WHERE `author_id` = ? ORDER BY `published_at` DESC , `id` DESC LIMIT ?"
)
SLOW = "e" * 64


@pytest.mark.parametrize(
    ("statement", "expected"),
    [
        (f"{FOLLOWERS} ORDER BY `follower_id` LIMIT ?", ("user_follow", ("followee_id",), ("follower_id",))),
        (VIDEOS, ("video_info", ("author_id",), ("published_at", "id"))),
        (
            "SELECT `a` FROM `user_follow` WHERE `follower_id` = ? AND `followee_id` IN (...)",
            ("user_follow", ("follower_id", "followee_id"), ()),
        ),
        ("SELECT `id` FROM `t` WHERE STATUS = ? AND `at` <= ? LIMIT ?", ("t", ("status",), ("at",))),
        ("SELECT MAX ( `id` ) FROM `t` WHERE `at` >= ?", ("t", (), ("at",))),
    ],
)
def test_the_columns_come_from_the_statement(statement: str, expected: tuple[Any, ...]) -> None:
    found = lookup(statement)
    assert found == Lookup(*expected)
    assert needs(statement) == Needs(found.table, found.equal, found.columns)


@pytest.mark.parametrize(
    "statement",
    [
        "SELECT `a` FROM `t` WHERE `b` = ? OR `c` = ?",
        "SELECT `a` FROM `t` WHERE `b` = ? AND ( `c` = ? OR `d` = ? )",
        "SELECT `a` FROM `t` `x` JOIN `u` ON `x` . `a` = `u` . `a` WHERE `x` . `b` = ?",
        "SELECT `a` FROM `t` WHERE `b` = ? AND EXISTS ( SELECT ? FROM `u` WHERE `c` = ? )",
        "SELECT `a` FROM `t` WHERE `b` = ? UNION SELECT `a` FROM `u` WHERE `c` = ?",
        "SELECT `a` FROM `t` WHERE `at` <= NOW (?)",
        "SELECT `a` FROM `t` WHERE `at` BETWEEN ? AND ?",
        "SELECT `a` FROM `t` WHERE `b` IS NULL",
        "SELECT `a` FROM `t`",
        "UPDATE `t` SET `a` = ? WHERE `b` = ?",
        "SELECT `a` FROM `t` WHERE `b` = ? ...",
    ],
)
def test_nothing_is_claimed_about_a_statement_that_is_not_simple(statement: str) -> None:
    assert lookup(statement) is None and needs(statement) is None


def test_an_index_serves_a_statement_that_compares_its_first_column() -> None:
    page = lookup(FOLLOWERS)
    assert page and page.columns == ("followee_id", "follower_id")
    assert page.served({"any_name": ["followee_id"]})
    assert not page.served({"PRIMARY": ["follower_id", "followee_id"]})  # everybody's followers, in order
    assert not page.served({})
    ranged = Lookup("t", (), ("at", "id"))
    assert ranged.served({"x": ["at"]}) and not ranged.served({"x": ["id", "at"]})


def indexes(**found: list[str]) -> list[SnapshotReading]:
    """A list that calls nothing missing, as if the names were all that somebody looked at."""
    data = {"table": "user_follow", "indexes": {"PRIMARY": ["follower_id", "followee_id"]} | found}
    kept = [r for r in scene("missing_index") if r.tool != "mysql_table_indexes"]
    return [*kept, reading("mysql_table_indexes", {"table": "user_follow"}, 60, data | {"missing": []})]


def test_the_report_names_the_query_the_table_and_the_columns(make: Make) -> None:
    sample = make("missing_index")
    result = run(STRATEGIES["search"], sample)
    [slow] = result.report.slow_queries
    assert (slow.digest_id, slow.table, slow.lookup_columns) == (
        PAGE,
        "user_follow",
        ["followee_id", "follower_id"],
    )
    assert slow.lacks_index and slow.rows_before == 500 and slow.rows_during == 400_000
    text = as_text(result.report, {e.evidence_id: e for e in result.evidence})
    assert "从 500 增加到 400,000" in text and "缺少的索引：user_follow（followee_id，follower_id）" in text


def test_the_name_of_an_index_does_not_make_it_the_right_one(make: Make) -> None:
    sample = make("missing_index", indexes(idx_followers=["follower_id"]))
    result = run(STRATEGIES["search"], sample)
    assert [cause.type for cause in result.report.root_causes] == ["mysql.missing_index"]
    assert judge(sample, result).passed


def test_an_index_under_another_name_is_not_missing(make: Make) -> None:
    kept = [r for r in indexes(idx_renamed=["followee_id"]) if r.tool != "mysql_explain"]
    sample = make("missing_index", [*kept, plan(PAGE, "idx_renamed")])
    result = run(STRATEGIES["search"], sample)
    report = result.report
    assert report.verdict == "unknown"
    assert "mysql.missing_index" in {entry.type for entry in report.ruled_out}
    [slow] = report.slow_queries  # still true, and still worth knowing
    assert slow.lacks_index is False
    assert "已有能用上查询条件的索引" in as_text(report, {e.evidence_id: e for e in result.evidence})


def costing(rows: float, ms: float, statement: str = VIDEOS) -> list[SnapshotReading]:
    """A second statement that grew by so much, next to a healthy page of followers."""
    changed = []
    for r in scene("no_fault"):
        if r.tool == "mysql_top_digests":
            runs = {at(-1): 100, at(29): 200, at(59): 300}[r.observed_at]
            late = max(runs - 200, 0)
            row = r.data["digests"][0] | {"digest_id": SLOW, "statement": statement, "executions": runs}
            row |= {"rows_examined": 10 * (runs - late) + round(10 * rows * late)}
            row |= {"total_ms": 1.0 * (runs - late) + ms * late}
            r = r.model_copy(update={"data": {"digests": [*r.data["digests"], row]}})
        changed.append(r)
    return changed


def grown(sample: Sample) -> list[SlowQuery]:
    return measure(sample).slow


@pytest.mark.parametrize(("rows", "ms", "slow"), [(9.7, 1.5, 0), (50, 1.5, 0), (9, 50, 0), (50, 3, 1)])
def test_slow_takes_more_rows_and_more_time(make: Make, rows: float, ms: float, slow: int) -> None:
    assert len(grown(make("no_fault", costing(rows, ms)))) == slow


def test_another_slow_query_is_told_and_not_blamed_on_the_followers(make: Make) -> None:
    [slow] = grown(make("no_fault", costing(1000, 80)))
    assert (slow.table, slow.lookup_columns) == ("video_info", ["author_id", "published_at", "id"])
    assert slow.lacks_index is None  # nobody has the list of that table here


def slower(statement: str, *others: SnapshotReading) -> list[SnapshotReading]:
    """The index is gone and videos are late, but it is this statement that got slow, and not the page."""
    left = ("mysql_top_digests", *(r.tool for r in others))
    return [
        *(r for r in scene("missing_index") if r.tool not in left),
        *(r for r in costing(800, 400, statement) if r.tool == "mysql_top_digests"),
        *others,
    ]


@pytest.mark.parametrize(
    "statement",
    [
        "SELECT `follower_id` FROM `user_follow` WHERE `followee_id` = ? OR `follower_id` = ?",
        "SELECT COUNT ( * ) FROM `user_follow` WHERE `followee_id` = ? AND `follower_id` > ?",
        "SELECT `follower_id` FROM `user_follow` WHERE `followee_id` = ?",
    ],
)
def test_a_slow_query_that_the_fan_out_never_runs_delays_no_video(make: Make, statement: str) -> None:
    sample = make("missing_index", slower(statement))
    result = run(STRATEGIES["search"], sample)
    assert "mysql.missing_index" not in {cause.type for cause in result.report.root_causes}
    assert [query.statement for query in result.report.slow_queries] == [statement]
    good = run(reference.right(make("missing_index")), make("missing_index"))
    claim = result.report.model_copy(
        update={"verdict": "fault", "root_causes": good.report.root_causes, "candidates": []}
    )
    assert any(p.startswith("index_not_named") for p in judge(sample, replace(result, report=claim)).unmet)


def test_the_indexes_of_a_slow_table_are_asked_for(make: Make) -> None:
    lacking = {"table": "video_info", "indexes": {"PRIMARY": ["id"]}, "missing": ["idx_video_author"]}
    listed = reading("mysql_table_indexes", {"table": "video_info"}, 60, lacking)
    sample = make("missing_index", [*slower(VIDEOS), listed])
    result = run(STRATEGIES["search"], sample)
    [slow] = result.report.slow_queries
    assert (slow.table, slow.lacks_index) == ("video_info", True)
    assert not [p for p in judge(sample, result).violations if p.startswith("unfounded_query")]


def test_statements_that_cannot_be_compared_are_counted(make: Make) -> None:
    readings = []
    for r in slower(VIDEOS):
        if r.tool == "mysql_top_digests" and r.observed_at < at(59):
            r = r.model_copy(update={"data": {"digests": r.data["digests"][:-1]}})
        readings.append(r)
    report = run(STRATEGIES["search"], make("missing_index", readings)).report
    assert report.slow_queries == []
    assert any("有 1 条 SQL 语句没有" in text for text in report.unknowns)


def test_the_same_load_without_a_fault_is_normal(make: Make) -> None:
    sample = make("no_fault")
    result = run(STRATEGIES["search"], sample)
    assert judge(sample, result).passed and grown(sample) == []
    missing = [r for r in scene("no_fault") if r.tool != "check_inbox_membership"]
    assert "insufficient_evidence:normal" in judge(make("no_fault", missing), result).failures


@pytest.mark.parametrize(
    ("change", "problem"),
    [
        ({"rows_during": 300_000}, "unfounded_query"),
        ({"ms_before": 5}, "unfounded_query"),
        ({"executions": 7}, "unfounded_query"),
        ({"statement": VIDEOS}, "unfounded_query"),
        ({"table": "video_info"}, "unfounded_query"),
        ({"lacks_index": False}, "unfounded_query"),
        ({"lacks_index": None}, "unfounded_query"),
        ({"lookup_columns": ["follower_id"]}, "unfounded_query"),
        ({"lookup_columns": ["followee_id"]}, "unfounded_query"),
        ({"lookup_columns": ["followee", "follower_id"]}, "unfounded_query"),
        ({"table": None, "lookup_columns": [], "lacks_index": None}, "unfounded_query"),
    ],
)
def test_the_oracle_checks_what_is_told_about_a_query(
    make: Make, change: dict[str, Any], problem: str
) -> None:
    sample = make("missing_index")
    good = run(reference.right(sample), sample)
    assert judge(sample, good).passed
    [query] = good.report.slow_queries
    wrong = judge(sample, reference._with(good, slow_queries=[query.model_dump() | change]))
    assert not wrong.passed
    assert any(found.startswith(problem) for found in (*wrong.violations, *wrong.unmet))
    assert "untold_query" in judge(sample, reference._with(good, slow_queries=[])).unmet
