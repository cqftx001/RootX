"""Whether the query that suffers, its table and the columns that lack an index are found, and nothing where
every index is there, above all under the very load of F01. It decides nothing, like ``onsets``."""

import json
from dataclasses import dataclass

from eval.cases import CASES, CONTROLS
from eval.facts import FOLLOWER_PAGE, Grown
from eval.oracle import INDEX, judge
from eval.runner import run
from eval.samples import Sample, load
from lab.experiment import truth_dir
from rootcause.contracts.diagnosis import SlowQuery
from rootcause.diagnosis import queries
from rootcause.diagnosis.casebook import Casebook, windows
from rootcause.diagnosis.engine import STRATEGIES
from rootcause.resources import INVENTORY
from rootcause.tools import models as m
from rootcause.tools.budget import BudgetMeter
from rootcause.tools.replay import ReplayBackend
from rootcause.tools.toolbox import Toolbox

type Rows = dict[str, m.DigestStat]


@dataclass(frozen=True)
class Measured:
    before: Rows  # what MySQL told of, by digest
    during: Rows
    slow: list[SlowQuery]

    @property
    def expected(self) -> set[str]:
        """The slow ones, worked out apart from the diagnosis."""
        both = self.before.keys() & self.during.keys()
        ran = [digest for digest in both if self.before[digest].executions and self.during[digest].executions]
        return {digest for digest in ran if Grown(self.before[digest], self.during[digest]).slow}

    @property
    def compared(self) -> bool:
        """Whether the query of the fan-out ran before and during the incident."""
        return all((row := self.page(rows)) and row.executions for rows in (self.before, self.during))

    def page(self, rows: Rows) -> m.DigestStat | None:
        """The query by which the fan-out reads the followers."""
        return next((row for row in rows.values() if row.statement == FOLLOWER_PAGE), None)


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
    readings = [case.ask("mysql_top_digests", limit=20, window=window) for window in windows(incident)]
    for table in INVENTORY.tables:
        case.ask("mysql_table_indexes", table=table)
    before, during = ({row.digest_id: row for row in r.data.digests} if r.data else {} for r in readings)
    return Measured(before, during, queries.slow(case))


def target(query: SlowQuery) -> str:
    """The canonical name of the index that is missing, as far as it is registered."""
    spelled = f"{query.table}({','.join(query.lookup_columns)})"
    return INVENTORY.root_cause_targets[INDEX].get(spelled, spelled) if query.lacks_index else ""


def _cost(found: Measured) -> str:
    before, during = found.page(found.before), found.page(found.during)
    ran = " -> ".join(str(row.executions) if row else "?" for row in (before, during))
    if not found.compared:
        return f"{ran:<13} {'cannot be compared':<36}"
    grown = Grown(before, during)
    rows, ms = grown.rows, grown.ms
    return f"{ran:<13} {f'{rows[0]:.0f} -> {rows[1]:.0f}  {ms[0]:.2f} -> {ms[1]:.2f}':<36}"


def main() -> int:
    print("sample  executions  rows  ms (each before -> during, of the query for followers)  index it lacks")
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
        lacks = {target(query) for query in found.slow if query.statement == FOLLOWER_PAGE} - {""}
        measured = found.compared or not (dropped or sample.case in CONTROLS)
        right = measured and lacks == dropped and {query.digest_id for query in found.slow} == found.expected
        wrong += not right
        print(f"{name:<7} {_cost(found)} {', '.join(lacks) or '-'}{'' if right else '  WRONG'}")
        for query in found.slow:
            if query.statement != FOLLOWER_PAGE:
                print(
                    f"        also slow, {target(query) or 'no index known to lack'}: {query.statement[:70]}"
                )
        if sample.case in CONTROLS:
            judged = judge(sample, run(STRATEGIES["search"], sample))
            wrong += not judged.passed
            print(f"        the diagnosis says {judged.verdict}, {'right' if judged.passed else 'WRONG'}")
    print(f"{wrong} wrong")
    return bool(wrong)
