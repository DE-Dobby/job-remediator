"""The declared write targets file (config/job_outputs.yaml) and its loader."""
import pathlib
import re

import pytest
import yaml

from remediator import cli

ROOT = pathlib.Path(__file__).resolve().parent.parent
FILE = ROOT / "config" / "job_outputs.yaml"
JOBS = ROOT / "faults" / "jobs"


def test_the_shipped_file_loads():
    declared = cli.load_outputs(FILE)
    for job in declared:
        assert job["scheduler"] and job["task_id"]
        for o in job.get("outputs") or []:
            assert o["rerun_safe"] in ("yes", "no", "unknown")
    assert len({(j["scheduler"], j.get("workflow_id"), j["task_id"]) for j in declared}) == len(declared)


WRITER = "iceberg_commit_conflict.py"


HANG = "hang_sleep.py"
WRITES = re.compile(r"\.write\b|\.save\(|saveAsTable|insertInto|writeTo|writeStream|"
                    r"INSERT |MERGE |CREATE TABLE", re.IGNORECASE)


def all_jobs():
    return yaml.safe_load((ROOT / "faults" / "jobs.yaml").read_text())["jobs"]


def reproduction_jobs():
    """Return (jobs that end in the noop sink, the commit-conflict writers)."""
    jobs = all_jobs()
    writers = {n for n, j in jobs.items() if j["main"] == WRITER}
    hangs = {n for n, j in jobs.items() if j["main"] == HANG}
    return set(jobs) - writers - hangs, writers


def declared_jobs():
    return {j["job"]: j for j in cli.load_outputs(FILE)}


def test_jobs_that_write_nothing_are_not_declared():
    """Eight reproduction jobs end in the noop sink. If one starts writing a table or a
    path, it has to be declared (and this test updated) rather than stay unlisted."""
    silent, _ = reproduction_jobs()
    assert len(silent) == 8
    common = (JOBS / "_common.py").read_text()
    assert re.findall(r"\.write\b.*", common) == ['.write.format("noop").mode("overwrite").save()']
    for name in sorted(silent):
        code = (JOBS / f"{name}.py").read_text()
        assert "_common.run(" in code, name
        assert not WRITES.search(code), f"{name} writes something: declare it"
    assert not silent & set(declared_jobs())


def test_the_jobs_that_hang_write_nothing_and_have_a_deadline():
    """The two hang jobs are one script that only sleeps in its tasks. They never end,
    so each needs the deadline that gets it judged, and no state can be expected."""
    jobs = all_jobs()
    hangs = {n: j for n, j in jobs.items() if j["main"] == HANG}
    assert set(hangs) == {"hang_no_executors", "hang_stuck_stage"}
    code = (JOBS / HANG).read_text()
    assert not WRITES.search(code) and "_common.run(" not in code
    assert "time.sleep(" in code
    for name, job in hangs.items():
        assert job["timeout_s"] > 0 and "expect" not in job, name
    assert not set(hangs) & set(declared_jobs())
    # Nothing else has a deadline: a job that fails by itself needs none.
    assert {n for n, j in jobs.items() if j.get("timeout_s")} == set(hangs)


def test_the_executor_of_hang_no_executors_fits_no_node():
    """What makes it hang: its executor asks for more memory than an agent node has
    (infra/k3d/cluster.yaml), while its driver and the other hang job's executor fit."""
    cfg = yaml.safe_load((ROOT / "faults" / "jobs.yaml").read_text())
    cluster = yaml.safe_load((ROOT / "infra" / "k3d" / "cluster.yaml").read_text())

    def mb(value):
        return int(value[:-1]) * (1024 if value.endswith("g") else 1)

    node = mb(cluster["options"]["runtime"]["agentsMemory"])
    none, stuck = ({**cfg["defaults"]["executor"], **(cfg["jobs"][n].get("executor") or {})}
                   for n in ("hang_no_executors", "hang_stuck_stage"))
    assert mb(none["memory"]) > node
    assert mb(cfg["defaults"]["driver"]["memory"]) < node
    assert mb(stuck["memory"]) < node


def test_the_commit_conflict_writers_declare_the_table_their_code_writes():
    """The declaration has to name the job as the Airflow adapter will (deployment,
    dag_id, task_id) and the table as the code does, or nothing is grouped."""
    _, writers = reproduction_jobs()
    assert writers == {"commit_conflict_a", "commit_conflict_b", "commit_conflict_c"}
    declared = declared_jobs()
    assert set(declared) == writers
    code = (JOBS / WRITER).read_text()
    catalog = re.search(r'^CATALOG = "(\w+)"', code, re.M).group(1)
    namespace = re.search(r'^NAMESPACE = f"\{CATALOG\}\.(\w+)"', code, re.M).group(1)
    table = re.search(r'^TABLE = f"\{NAMESPACE\}\.(\w+)"', code, re.M).group(1)
    for name in writers:
        d = declared[name]
        # dags/spark_jobs.py: dag_id=f"spark_{job}", task_id="run"; the deployment name
        # is REMEDIATOR_SCHEDULER's default.
        assert (d["scheduler"], d["workflow_id"], d["task_id"]) == (
            "airflow:local", f"spark_{name}", "run")
        assert d["outputs"] == [{"kind": "iceberg_table",
                                 "identifier": f"{catalog}.{namespace}.{table}",
                                 "write_mode": "overwrite_partition", "rerun_safe": "yes"}]
    # What the declaration says about the write is what the code does: one whole
    # partition replaced, by rows that depend only on the writer.
    assert code.count(".writeTo(TABLE).overwritePartitions()") == 1
    assert not re.search(r"\.append\(\)|INSERT INTO|MERGE INTO|rand\(|uuid|current_timestamp", code)
    assert "PARTITIONED BY (day)" in code and "'commit.retry.num-retries' = '0'" in code


def test_a_declaration_is_read_and_checked(tmp_path):
    f = tmp_path / "outputs.yaml"
    f.write_text("""
jobs:
  - scheduler: airflow:local
    workflow_id: spark_orders_daily
    task_id: run
    job: orders_daily
    outputs:
      - {kind: iceberg_table, identifier: lake.sales.orders, write_mode: merge, rerun_safe: yes}
      - {kind: path, identifier: "s3a://lake/export/", write_mode: append, rerun_safe: "no"}
      - {kind: jdbc_table, identifier: public.orders}
""")
    [job] = cli.load_outputs(f)
    # A bare YAML yes is a boolean; it is read as the word.
    assert [o.get("rerun_safe") for o in job["outputs"]] == ["yes", "no", None]
    f.write_text("jobs: []\n")
    assert cli.load_outputs(f) == []
    f.write_text("")
    assert cli.load_outputs(f) == []


@pytest.mark.parametrize("text,needle", [
    ("jobs: [{task_id: run}]", "scheduler"),
    ("jobs: [{scheduler: a}]", "task_id"),
    ("jobs: [{scheduler: a, task_id: run, outputs: [{kind: view, identifier: x}]}]", "kind"),
    ("jobs: [{scheduler: a, task_id: run, outputs: [{kind: path}]}]", "identifier"),
    ("jobs: [{scheduler: a, task_id: run, outputs: [{kind: path, identifier: x, "
     "write_mode: upsert}]}]", "write_mode"),
    ("jobs: [{scheduler: a, task_id: run, outputs: [{kind: path, identifier: x, "
     "rerun_safe: maybe}]}]", "rerun_safe"),
])
def test_a_wrong_declaration_is_refused_by_name(tmp_path, text, needle):
    f = tmp_path / "outputs.yaml"
    f.write_text(text)
    with pytest.raises(ValueError, match=needle):
        cli.load_outputs(f)


def test_write_evidence_is_read_per_output_and_a_bare_off_is_not_lost(tmp_path):
    """YAML reads a bare off as false, like a bare no."""
    f = tmp_path / "o.yaml"
    out = "      - {kind: jdbc_table, identifier: db.t, rerun_safe: 'no', write_evidence: %s}\n"
    head = "jobs:\n  - scheduler: s\n    task_id: t\n    outputs:\n"
    for written, read in (("off", "off"), ("'off'", "off"), ("on", "on")):
        f.write_text(head + out % written)
        assert cli.load_outputs(f)[0]["outputs"][0]["write_evidence"] == read
    f.write_text(head + out % "never")
    with pytest.raises(ValueError, match="write_evidence must be on or off"):
        cli.load_outputs(f)
