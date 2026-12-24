"""Whether the query that suffers, its table and the columns that lack an index are found, and nothing where
every index is there, above all under the very load of F01. It decides nothing, like ``onsets``."""

import json
from dataclasses import dataclass

from eval.cases import CASES, CONTROLS
from eval.facts import FOLLOWER_PAGE
from eval.oracle import INDEX, judge
from eval.runner import run
from eval.samples import Sample, load
from lab.experiment import truth_dir
from rootcause.contracts.diagnosis import SlowQuery
from rootcause.diagnosis import queries
from rootcause.diagnosis.casebook import Casebook, windows
from rootcause.diagnosis.engine import STRATEGIES
from rootcause.resources import INVENTORY
from rootcause.tools.budget import BudgetMeter
from rootcause.tools.replay import ReplayBackend
from rootcause.tools.toolbox import Toolbox


@dataclass(frozen=True)
class Measured:
    page: queries.Change | None  # of the busiest variant of the query that reads the followers
    executions: tuple[int | str, int] | None  # None: it is not among the statements that MySQL told of
    slow: list[SlowQuery]


def measure(sample: Sample) -> Measured:
    """Looks at the statistics and at the indexes of every table, whatever the incident is about, and with
    nothing hidden."""
    recorded, incident = sample.snapshot, sample.snapshot.incident
    box = Toolbox(
        run_id="queries",
        scope=recorded.scope,
        window=incident.window,
        baseline=incident.baseline,
        budget=BudgetMeter(sample.case.budget.model_copy(update={"calls": 20})),
        backend=ReplayBackend(recorded),
    )
    case = Casebook(incident, box)
    before, during = (case.ask("mysql_top_digests", limit=20, window=w) for w in windows(incident))
    for table in INVENTORY.tables:
        case.ask("mysql_table_indexes", table=table)
    rows = [
        {d.digest_id: d for d in r.data.digests if d.statement.startswith(FOLLOWER_PAGE)} if r.data else {}
        for r in (before, during)
    ]
    page = max(rows[1].values(), key=lambda d: d.executions, default=None)
    if page is None:
        return Measured(None, None, queries.slow(case))
    ran = rows[0][page.digest_id].executions if page.digest_id in rows[0] else "?"
    return Measured(queries.change(case, page.digest_id), (ran, page.executions), queries.slow(case))


def named(query: SlowQuery) -> str:
    """The canonical name of the index that is missing, as far as it is registered."""
    if not query.lacks_index:
        return ""
    spelled = f"{query.table}({','.join(query.lookup_columns)})"
    return INVENTORY.root_cause_targets[INDEX].get(spelled, spelled)


def main() -> int:
    print("sample  executions  rows  ms (each before -> during, of the query for followers)  indexes missing")
    wrong = 0
    for name, sample in load((*CASES, *CONTROLS)).items():
        if isinstance(sample, str):
            print(f"{name}: no sample, {sample}")
            wrong += 1
            continue
        folder = truth_dir() / sample.snapshot.incident.incident_id
        truth = json.loads((folder / "truth.json").read_text(encoding="utf-8"))
        dropped = {factor["target"] for factor in truth["injected_factors"] if factor["type"] == INDEX}
        found = measure(sample)
        missing = [name for query in found.slow if (name := named(query))]
        cost = "not in both windows"
        if page := found.page:
            rows, ms = (page.before.rows, page.during.rows), (page.before.ms, page.during.ms)
            cost = f"{rows[0]:.0f} -> {rows[1]:.0f}  {ms[0]:.2f} -> {ms[1]:.2f}"
        right = set(missing) == dropped and len(missing) == len(dropped)
        wrong += not right
        ran = " -> ".join(map(str, found.executions)) if found.executions else "not seen"
        print(f"{name:<7} {ran:<13} {cost:<36} {', '.join(missing) or '-'}{'' if right else '  WRONG'}")
        for query in found.slow:
            if not query.lacks_index:
                print(f"        slow for another reason, or nobody knows: {query.statement[:80]}")
        if sample.case in CONTROLS:
            judged = judge(sample, run(STRATEGIES["search"], sample))
            wrong += not judged.passed
            print(f"        the diagnosis says {judged.verdict}, {'right' if judged.passed else 'wrong'}")
    print(f"{wrong} wrong")
    return bool(wrong)
