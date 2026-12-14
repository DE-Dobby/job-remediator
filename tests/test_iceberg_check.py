"""The commit check that ships for Iceberg tables (remediator/iceberg_check.py): which
snapshots count as the failed attempt's, read from a fake catalog, and from a real
PyIceberg SQL catalog in a temporary directory when PyIceberg is installed."""
import datetime as dt
import subprocess
import sys

import pytest

from remediator import cli, commit_check, config, iceberg_check
from remediator.commit_check import ask
from remediator.iceberg_check import COMMITTED, NOT_COMMITTED, UNKNOWN, check, verdict

APP, OTHER = "spark-11aa", "spark-22bb"
START, END = "2026-12-14T01:00:00Z", "2026-12-14T01:05:00Z"
ORDERS = {"kind": "iceberg_table", "identifier": "lake.sales.orders", "commit_check": "iceberg"}
FACTS = {"app_id": APP, "unit": "orders-ab12-t1", "job": "orders", "run_key": "r1",
         "attempt": 1, "started_at": START, "failed_at": END}


def ms(clock: str) -> int:
    """Epoch milliseconds of a time on 2026-12-14, UTC."""
    return int(dt.datetime.fromisoformat(f"2026-12-14T{clock}+00:00").timestamp() * 1000)


def snap(clock: str, app: str | None = None, key: str = "spark.app.id", **summary) -> dict:
    if app:
        summary[key] = app
    return {"timestamp_ms": ms(clock), "summary": summary}


@pytest.fixture(autouse=True)
def settings(monkeypatch):
    monkeypatch.setattr(config, "ICEBERG_CLOCK_SKEW_S", 60.0)
    monkeypatch.setattr(config, "COMMIT_CHECK_TIMEOUT_S", 30.0)
    monkeypatch.setattr(config, "commit_check_command", lambda name: None)


# ---------------------------------------------------------------- whose a snapshot is

@pytest.mark.parametrize("key", ["spark.app.id", "app-id"])
def test_a_snapshot_with_the_attempts_application_id_was_committed_by_it(key):
    snaps = [snap("00:10:00", OTHER), snap("01:03:00", APP, key), snap("01:04:00", OTHER)]
    assert verdict(snaps, APP, START, END) == (
        COMMITTED, "a snapshot of the table carries this attempt's application id")


def test_its_application_id_decides_whenever_the_snapshot_was_stamped():
    """A clock that is far off, or a start time nobody collected."""
    assert verdict([snap("09:00:00", APP)], APP, START, END)[0] == COMMITTED
    assert verdict([snap("01:03:00", APP)], APP)[0] == COMMITTED


def test_snapshots_that_all_name_another_writer_are_not_the_attempts():
    snaps = [snap("01:01:00", OTHER), snap("01:02:00", OTHER, "app-id"),
             snap("01:03:00", **{"engine-name": "flink"})]
    assert verdict(snaps, APP, START, END) == (
        NOT_COMMITTED, "none of the 3 snapshot(s) committed while the attempt ran is this "
                       "application's")
    assert verdict([], APP, START, END)[0] == NOT_COMMITTED


def test_a_snapshot_from_the_attempts_time_that_names_no_writer_leaves_it_open():
    snaps = [snap("01:01:00", OTHER), snap("01:02:00"),
             snap("01:03:00", **{"engine-name": "Spark"})]
    assert verdict(snaps, APP, START, END) == (
        UNKNOWN, "2 snapshot(s) committed while the attempt ran do not say which application "
                 "wrote them")


def test_only_snapshots_from_the_attempts_time_are_looked_at():
    """Older ones, and ones stamped after the driver had ended, cannot be its own. The
    allowed clock difference (60s here) widens both ends."""
    assert verdict([snap("00:58:00"), snap("01:07:00")], APP, START, END)[0] == NOT_COMMITTED
    assert verdict([snap("00:59:30")], APP, START, END)[0] == UNKNOWN
    assert verdict([snap("01:05:30")], APP, START, END)[0] == UNKNOWN
    assert verdict([snap("00:58:00")], APP, START, END, skew_s=600)[0] == UNKNOWN
    # with no end time, everything since the start counts
    assert verdict([snap("09:00:00")], APP, START)[0] == UNKNOWN
    assert verdict([snap("09:00:00", OTHER)], APP, START) == (
        NOT_COMMITTED, "none of the 1 snapshot(s) committed since the attempt started is "
                       "this application's")


def test_without_a_start_time_only_a_match_is_an_answer():
    assert verdict([snap("01:01:00", OTHER)], APP, None, END) == (
        UNKNOWN, "when the attempt started is not known")
    assert verdict([snap("01:01:00", OTHER)], APP, "yesterday", END)[0] == UNKNOWN


def test_an_attempt_without_an_application_id_has_only_its_time():
    """A Spark job read from an Airflow task log: any snapshot while it ran may be its."""
    assert verdict([snap("00:10:00", OTHER), snap("02:00:00")], "", START, END) == (
        NOT_COMMITTED, "no snapshot was committed while the attempt ran")
    answer, why = verdict([snap("01:02:00", OTHER)], "", START, END)
    assert answer == UNKNOWN and "no application id to tell whose" in why
    assert verdict([], "", START, None) == (
        UNKNOWN, "the attempt has no application id and no end time")


def test_times_are_read_as_the_collectors_give_them():
    aware = dt.datetime(2026, 12, 14, 1, 0, tzinfo=dt.timezone.utc)
    for start in (aware, aware.replace(tzinfo=None), "2026-12-14T01:00:00+00:00",
                  "2026-12-14T10:00:00+09:00", "2026-12-14 01:00:00"):
        assert verdict([snap("00:58:00"), snap("01:02:00", OTHER)], APP, start, END)[0] == NOT_COMMITTED
        assert verdict([snap("01:02:00")], APP, start, END)[0] == UNKNOWN


def test_a_snapshot_without_a_time_is_no_answer():
    assert verdict([{"summary": {}}], APP, START, END) == (
        UNKNOWN, "a snapshot of the table has no time")


# ---------------------------------------------------------------- reading the catalog

class Summary(dict):
    """Like PyIceberg's: the operation apart, the rest as additional_properties."""
    @property
    def additional_properties(self):
        return dict(self)


class Catalog:
    def __init__(self, tables):
        self.tables, self.asked = tables, []

    def load_table(self, identifier):
        self.asked.append(identifier)
        if identifier not in self.tables:
            raise LookupError(f"NoSuchTable: {'.'.join(identifier)} at https://polaris.internal")
        snaps = [type("Snapshot", (), {"timestamp_ms": s["timestamp_ms"],
                                       "summary": s["summary"] and Summary(s["summary"])})
                 for s in self.tables[identifier]]
        return type("Table", (), {"metadata": type("Metadata", (), {"snapshots": snaps})})


def loader(catalog, names=("lake",)):
    def load(name):
        if name not in names:
            raise ValueError(f"no catalog {name} at https://polaris.internal")
        return catalog
    return load


def test_the_catalog_is_the_first_part_of_the_identifier_the_rest_is_the_table():
    catalog = Catalog({("sales", "eu", "orders"): [snap("01:02:00", APP)],
                       ("sales", "orders"): [snap("01:02:00", OTHER),
                                             {"timestamp_ms": ms("00:01:00"), "summary": None}]})
    assert check("lake.sales.eu.orders", APP, START, END, loader(catalog))[0] == COMMITTED
    assert check("lake.sales.orders", APP, START, END, loader(catalog))[0] == NOT_COMMITTED
    assert catalog.asked == [("sales", "eu", "orders"), ("sales", "orders")]


@pytest.mark.parametrize("identifier, why", [
    ("lake.sales.gone", "the table could not be read from its catalog (LookupError)"),
    ("other.sales.orders", "the catalog could not be opened (ValueError)"),
    ("sales.orders", "the output's identifier is not catalog.namespace.table"),
    ("lake..orders", "the output's identifier is not catalog.namespace.table"),
    ("", "the output's identifier is not catalog.namespace.table"),
])
def test_a_table_or_catalog_that_cannot_be_read_is_no_answer_and_is_not_named(identifier, why):
    """A missing table is not 'not committed': a catalog set up wrong would say the
    same. What the catalog answered stays out of the reason."""
    assert check(identifier, APP, START, END, loader(Catalog({}))) == (UNKNOWN, why)


def test_without_pyiceberg_it_is_no_answer():
    def load(name):
        raise ImportError("No module named 'pyiceberg'")
    assert check("lake.sales.orders", APP, START, END, load) == (
        UNKNOWN, "PyIceberg is not installed (the 'iceberg' extra)")


def test_an_attempt_nothing_identifies_does_not_reach_the_catalog():
    catalog = Catalog({})
    assert check("lake.sales.orders", "", None, END, loader(catalog)) == (
        UNKNOWN, "the attempt has no application id and no start time")
    assert not catalog.asked


# ---------------------------------------------------------------- as a commit_check

def answers(*lines, rc=0):
    seen = []

    def run(argv, **kw):
        seen.append((argv, kw))
        return subprocess.CompletedProcess(argv, rc, "\n".join(lines) + "\n", "")
    return run, seen


def test_the_check_needs_no_command_and_runs_as_its_own_process_under_the_timeout():
    run, seen = answers("why: none of the 0 snapshot(s) ...", "not_committed")
    assert ask(ORDERS, FACTS, run) == (NOT_COMMITTED, "")
    [(argv, kw)] = seen
    assert argv[0] == sys.executable and kw["timeout"] == 30.0
    assert argv[-4:] == ["--table=lake.sales.orders", f"--app-id={APP}",
                         f"--started-at={START}", f"--failed-at={END}"]
    run, _ = answers("why: a snapshot ...", "committed")
    assert ask(ORDERS, FACTS, run) == (COMMITTED, "")


def test_what_the_attempt_does_not_have_is_left_out_and_a_name_cannot_become_an_option(
        monkeypatch, capsys):
    run, seen = answers("unknown")
    started = dt.datetime(2026, 12, 14, 1, 0, tzinfo=dt.timezone.utc)
    ask({**ORDERS, "identifier": "--app-id=x"}, {"app_id": "", "started_at": started,
                                                 "failed_at": None}, run)
    argv = seen[0][0]
    assert argv[-2:] == ["--table=--app-id=x", "--started-at=2026-12-14T01:00:00+00:00"]
    got = []
    monkeypatch.setattr(iceberg_check, "check", lambda *a: got.append(a) or (UNKNOWN, "because"))
    assert iceberg_check.main(argv[-2:]) == 0
    assert got == [("--app-id=x", "", "2026-12-14T01:00:00+00:00", "")]
    assert capsys.readouterr().out == "why: because\nunknown\n"


def test_its_unknown_comes_with_its_reason_and_anything_else_is_no_answer():
    run, _ = answers("why: when the attempt started is not known", "unknown")
    assert ask(ORDERS, FACTS, run) == (UNKNOWN, "when the attempt started is not known")
    assert ask(ORDERS, FACTS, answers("unknown")[0]) == (UNKNOWN, "'iceberg' gave no answer")
    assert ask(ORDERS, FACTS, answers("Traceback ...")[0]) == (UNKNOWN, "'iceberg' gave no answer")
    assert ask(ORDERS, FACTS, answers("not_committed", rc=1)[0]) == (UNKNOWN, "'iceberg' exited 1")

    def slow(argv, **kw):
        raise subprocess.TimeoutExpired(argv, kw["timeout"])
    assert ask(ORDERS, FACTS, slow) == (UNKNOWN, "'iceberg' did not answer in 30s")


def test_it_is_only_for_iceberg_tables():
    run, seen = answers("not_committed")
    assert ask({**ORDERS, "kind": "path"}, FACTS, run) == (
        UNKNOWN, "commit_check 'iceberg' is for an output of kind iceberg_table")
    assert not seen


def test_declaring_it_on_another_kind_of_output_is_refused(tmp_path):
    f = tmp_path / "o.yaml"
    out = "jobs: [{scheduler: s, task_id: t, outputs: [{kind: %s, identifier: a.b.c, commit_check: iceberg}]}]"
    f.write_text(out % "iceberg_table")
    assert cli.load_outputs(f)[0]["outputs"][0]["commit_check"] == "iceberg"
    f.write_text(out % "jdbc_table")
    with pytest.raises(ValueError, match="commit_check iceberg is for an output of kind iceberg_table"):
        cli.load_outputs(f)


def test_a_command_set_under_its_name_replaces_it(monkeypatch):
    monkeypatch.setattr(config, "commit_check_command", lambda name: "my-check {identifier}")
    run, seen = answers("committed")
    assert ask(ORDERS, FACTS, run) == (COMMITTED, "")
    assert seen[0][0] == ["my-check", "lake.sales.orders"]


def test_the_process_starts_from_any_directory_and_answers_on_its_last_line(tmp_path, monkeypatch):
    """The real process, with no catalog set up for the name: its own unknown."""
    monkeypatch.chdir(tmp_path)
    for name in ("HOME", "PYICEBERG_HOME"):
        monkeypatch.setenv(name, str(tmp_path))
    answer, why = ask({**ORDERS, "identifier": "nocatalog_here.sales.orders"}, FACTS)
    assert answer == UNKNOWN
    assert why.startswith("the catalog could not be opened (") or why.startswith("PyIceberg is not")


# ---------------------------------------------------------------- a real catalog

@pytest.fixture
def lake(tmp_path, monkeypatch):
    """A PyIceberg SQL catalog named `lake` in a temporary directory, set up the way the
    check finds it: PyIceberg's environment variables."""
    pytest.importorskip("pyiceberg")
    pytest.importorskip("sqlalchemy")
    pa = pytest.importorskip("pyarrow")
    from pyiceberg.catalog import load_catalog
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("PYICEBERG_HOME", str(tmp_path))
    props = {"type": "sql", "uri": f"sqlite:///{tmp_path}/catalog.db",
             "warehouse": f"file://{tmp_path}/warehouse"}
    for key, value in props.items():
        monkeypatch.setenv(f"PYICEBERG_CATALOG__LAKE__{key.upper()}", value)
    catalog = load_catalog("lake", **props)     # this process read its settings already
    catalog.create_namespace("sales")
    table = catalog.create_table("sales.orders", schema=pa.schema([("id", pa.int64())]))

    def commit(**summary):
        table.append(pa.table({"id": [1]}), snapshot_properties=summary)
    return commit


def test_against_a_real_catalog(lake):
    """Snapshots written with the summary Spark's writer leaves, read back by the check's
    own process."""
    now = dt.datetime.now(dt.timezone.utc)
    facts = {**FACTS, "started_at": (now - dt.timedelta(minutes=5)).isoformat(),
             "failed_at": (now + dt.timedelta(minutes=5)).isoformat()}
    assert ask(ORDERS, facts) == (NOT_COMMITTED, "")                 # a table with no snapshot
    lake(**{"spark.app.id": OTHER, "app-id": OTHER, "engine-name": "spark"})
    assert ask(ORDERS, facts) == (NOT_COMMITTED, "")
    assert ask(ORDERS, {**facts, "app_id": ""})[0] == UNKNOWN        # only the time: whose?
    lake(**{"spark.app.id": APP, "app-id": APP, "engine-name": "spark"})
    assert ask(ORDERS, facts) == (COMMITTED, "")
    assert ask(ORDERS, {**facts, "app_id": OTHER}) == (COMMITTED, "")
    lake()                                                           # a writer that signs nothing
    assert ask(ORDERS, {**facts, "app_id": "spark-33cc"}) == (
        UNKNOWN, "1 snapshot(s) committed while the attempt ran do not say which application "
                 "wrote them")
    assert ask({**ORDERS, "identifier": "lake.sales.gone"}, facts) == (
        UNKNOWN, "the table could not be read from its catalog (NoSuchTableError)")


# ---------------------------------------------------------------- through a judgment

def test_a_job_declared_unsafe_is_rerun_or_escalated_on_what_the_catalog_says(world, monkeypatch):
    """The core hands the check the attempt's application id and its times."""
    from remediator.core import RunIdentity
    said, calls = ["why: ...", "not_committed"], []

    def run(argv, **kw):
        calls.append(argv)
        return subprocess.CompletedProcess(argv, 0, "\n".join(said) + "\n", "")
    monkeypatch.setattr(commit_check.subprocess, "run", run)
    world["ledger"].declare(RunIdentity("orders", "r1", 1, scheduler="test"),
                            "lake.sales.orders", "no", commit_check="iceberg")
    started = lambda ev: ev.update(writes={"state": "started", "code": "write_stage_started"})
    _, _, d = world["play"]("orders", "r1", {1: "udf_oom_killed"}, mutate=started)
    assert d.action == "adjust" and "says this attempt did not commit" in d.reason
    assert world["ledger"].decisions[-1]["rerun_evidence"] == "not_committed"
    assert calls[0][4] == "--table=lake.sales.orders" and calls[0][5].startswith("--app-id=spark-")

    said[:] = ["why: a snapshot of the table carries this attempt's application id", "committed"]
    _, _, d = world["play"]("orders", "r2", {1: "udf_oom_killed"}, mutate=started)
    assert d.action == "escalate" and world["ledger"].decisions[-1]["rerun_evidence"] == "committed"

    said[:] = ["why: 1 snapshot(s) committed while the attempt ran do not say which "
               "application wrote them", "unknown"]
    _, _, d = world["play"]("orders", "r3", {1: "udf_oom_killed"}, mutate=started)
    assert d.action == "escalate" and d.reason.endswith(
        "the commit_check of an output (iceberg_table) gave no answer: 1 snapshot(s) committed "
        "while the attempt ran do not say which application wrote them")
