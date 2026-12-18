"""graph/plan.py and graph/context.py: parsing and wording, with no database."""
import pytest

from remediator import config
from remediator.graph import context, plan
from remediator.jev import unsafe_strings

PLAN = """== Physical Plan ==
AppendData org.apache.iceberg.spark.source.SparkWrite$$Lambda@1, IcebergWrite(table=lake.db.out, format=PARQUET)
+- *(1) Project [id#1]
   +- BatchScan lake.db.events[id#1, v#2] lake.db.events (branch=null) [filters=, groupedBy=]
+- FileScan parquet [a#1] Location: InMemoryFileIndex(1 paths)[s3a://b/raw/x], PartitionFilters: []
"""


def test_a_plan_gives_its_reads_and_writes():
    got = plan.plan_tables(PLAN)
    assert got["writes"] == [("iceberg_table", "lake.db.out")]
    assert got["reads"] == [("iceberg_table", "lake.db.events"), ("path", "s3a://b/raw/x")]


def test_a_path_write_and_a_plan_that_says_nothing():
    got = plan.plan_tables("Execute InsertIntoHadoopFsRelationCommand s3a://b/out, false, Parquet")
    assert got == {"reads": [], "writes": [("path", "s3a://b/out")]}
    assert plan.plan_tables(None) == plan.plan_tables("") == {"reads": [], "writes": []}


@pytest.mark.parametrize("address,host", [
    ("jdbc:postgresql://user:secret@db.local:5432/x?password=zz", "db.local:5432"),
    ("https://user:pw@polaris:8181/api/catalog?token=t", "polaris:8181"),
    ("http://minio:9000", "minio:9000"), ("minio:9000", "minio:9000"), ("", None), (None, None)])
def test_an_address_is_cut_to_its_host_without_credentials(address, host):
    assert plan.host_of(address) == host


def test_infra_comes_from_the_conf_and_the_pods():
    conf = {"spark.sql.catalog.lake": "org.apache.iceberg.spark.SparkCatalog",
            "spark.sql.catalog.lake.uri": "https://u:p@polaris:8181/api?x=1",
            "spark.hadoop.fs.s3a.endpoint": "http://minio:9000"}
    got = plan.infra_of(conf, [("iceberg_table", "lake.db.t"), ("iceberg_table", "other.db.t")],
                        [{"node": "worker-2"}, {"node": "worker-2"}, {"role": "x"}])
    assert got == {"catalogs": {"lake": "lake@polaris:8181"}, "object_stores": ["minio:9000"],
                   "nodes": ["worker-2"], "dataset_catalog": {"lake.db.t": "lake"}}
    assert "secret" not in str(got) and "u:p" not in str(got)


def test_without_an_endpoint_the_warehouse_names_the_object_store():
    conf = {"spark.sql.catalog.lake.warehouse": "s3://bucket-a/wh"}
    assert plan.infra_of(conf)["object_stores"] == ["s3://bucket-a"]


def _ctx(**kw):
    base = {"error_code": "source_missing", "q1": None, "q4": None, "q6": None, "q3": [],
            "q2": {"upstream": [], "worst": None}}
    return {**base, **kw}


def _up(state, via="dataset"):
    return {"upstream": [{"job": "feeder", "via": via, "state": state, "failure_id": 7,
                          "job_id": 1, "job_run_id": 1, "dataset": "t"}], "worst": state}


def test_only_a_failed_upstream_stops_a_rerun_and_only_for_a_data_error():
    cls = {"error_code": "source_missing"}
    assert "feeder failed for the same data interval (failure 7)" in context.caution(
        _ctx(q2=_up("failed")), cls)
    assert "same run" in context.caution(_ctx(q2=_up("failed", "dag")), cls)
    for state in ("running", "missing", "succeeded"):
        assert context.caution(_ctx(q2=_up(state)), cls) is None
    assert context.caution(_ctx(q2=_up("failed")), {"error_code": "heap"}) is None
    assert context.caution(None, cls) is None
    assert "is still running" in context.wait_note(_ctx(q2=_up("running")), cls)
    assert "no run for this interval yet" in context.wait_note(_ctx(q2=_up("missing")), cls)
    assert context.wait_note(_ctx(q2=_up("failed")), cls) is None


def test_facts_are_categories_and_counts_that_pass_the_allow_list():
    ctx = _ctx(error_code="commit_conflict",
               q1={"known_targets": True, "writers": 2, "failures": [{}, {}]},
               q2=_up("failed"),
               q3=[{"kind": "catalog", "same_error_jobs": 3, "name": "lake@polaris:8181"},
                   {"kind": "k8s_node", "same_error_jobs": 0, "name": "worker-1"}],
               q4={"neighbour_jobs": 2, "neighbours": {"retry_after": {
                   "succeeded": 2, "failed_same": 1, "failed_other": 0}}},
               q6={"similar": [{"action": "retry_after", "outcome": "succeeded"},
                               {"action": "retry_after", "outcome": "failed_same"},
                               {"action": "adjust", "outcome": "succeeded"},
                               {"action": None, "outcome": None}]})
    facts = context.facts(ctx, "retry_after")
    assert facts == {
        "other_writers_of_same_table_failed_just_before": "2_to_3",
        "upstream_job_for_same_interval": "failed",
        # a catalog that other jobs fail on says nothing about a commit conflict
        "other_jobs_failing_on_shared_infrastructure": "none",
        "outage_widespread": "no",
        "similar_failures_before": "more_than_3",
        "this_kind_of_change_after_similar_failures": "completed 1 of 2 times",
        "this_kind_of_change_on_neighbour_jobs_with_this_error": "completed 2 of 3 times"}
    assert unsafe_strings({"graph": facts}) == []
    for secret in ("feeder", "polaris", "worker-1"):
        assert secret not in str(facts)


def test_an_outage_is_named_by_its_kind_for_an_error_type_that_says_it():
    q3 = [{"kind": "catalog", "same_error_jobs": 3, "name": "lake@polaris:8181"},
          {"kind": "k8s_node", "same_error_jobs": 2, "name": "worker-1"}]
    got = context.facts(_ctx(error_code="catalog_unavailable", q3=q3), "retry")
    assert got["other_jobs_failing_on_shared_infrastructure"] == "catalog"
    assert got["outage_widespread"] == ("yes" if 3 + 1 >= config.INFRA_MIN_JOBS else "no")
    got = context.facts(_ctx(error_code="pod_evicted", q3=q3), "retry")
    assert got["other_jobs_failing_on_shared_infrastructure"] == "k8s_node"


def test_a_question_that_could_not_be_asked_is_unknown_not_none():
    facts = context.facts({"error_code": "commit_conflict", "q1": None, "q2": None, "q3": None,
                           "q4": None, "q6": None}, "retry")
    assert set(facts.values()) == {"unknown"}
    assert context.facts(None, "retry") is None


def test_a_shared_cause_turns_an_immediate_rerun_into_a_bounded_spread_wait():
    cls = {"error_code": "catalog_unavailable"}
    group = {"incident_id": 5, "members": 3,
             "infra": {"kind": "catalog", "name": "lake@polaris:8181", "same_error_jobs": 2}}
    got = context.wait_instead({"infra_group": group}, cls, "unit-1")
    assert got is not None
    delay, why = got
    assert config.GRAPH_WAIT_S <= delay <= config.GRAPH_WAIT_S + config.GRAPH_WAIT_JITTER_S
    assert "catalog lake@polaris:8181 is failing for 2 other job(s) (incident 5)" in why
    assert context.wait_instead({"infra_group": group}, cls, "unit-1") == got      # same seed
    assert {context.wait_instead({"infra_group": group}, cls, f"u{i}")[0]
            for i in range(20)} != {delay}                                          # spread
    assert context.wait_instead({"infra_group": None, "q2": None}, cls, "u") is None
    assert context.wait_instead(None, cls, "u") is None
    late = _ctx(q2=_up("missing"))
    assert "waiting for it" in context.wait_instead(late, {"error_code": "source_missing"}, "u")[1]
    assert context.wait_instead(_ctx(q2=_up("failed")), {"error_code": "source_missing"}, "u") is None
