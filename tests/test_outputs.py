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


def test_the_reproduction_jobs_write_nothing_so_none_is_declared():
    """Every reproduction job ends in the noop sink. If one starts writing a table or a
    path, it has to be declared (and this test updated) rather than stay unlisted."""
    names = set(yaml.safe_load((ROOT / "faults" / "jobs.yaml").read_text())["jobs"])
    assert len(names) == 6
    common = (JOBS / "_common.py").read_text()
    assert re.findall(r"\.write\b.*", common) == ['.write.format("noop").mode("overwrite").save()']
    writes = re.compile(r"\.write\b|\.save\(|saveAsTable|insertInto|writeTo|writeStream|"
                        r"INSERT |MERGE |CREATE TABLE", re.IGNORECASE)
    for name in sorted(names):
        code = (JOBS / f"{name}.py").read_text()
        assert "_common.run(" in code, name
        assert not writes.search(code), f"{name} writes something: declare it"
    declared = {j.get("job") or j["task_id"] for j in cli.load_outputs(FILE)}
    declared |= {(j.get("workflow_id") or "").removeprefix("spark_") for j in cli.load_outputs(FILE)}
    assert not names & declared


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
