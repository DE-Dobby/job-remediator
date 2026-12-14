"""Settings applied by path to an ordinary SparkApplication manifest, so a team can point
RemediatedSparkJob at the manifest it has instead of writing a render function."""
import pathlib
import types

import pytest
import yaml

from remediator import core
from remediator.jobtypes.spark import template
from remediator.jobtypes.spark.classifier import current_value
from remediator.jobtypes.spark.collector import config_of

TEMPLATE = pathlib.Path(__file__).parent / "fixtures" / "templates" / "orders_sparkapp.yaml"


def _manifest():
    return template.load(TEMPLATE.read_text().replace("{{ ds }}", "2026-12-14"))


def test_every_rule_path_lands_where_the_operator_reads_it():
    settings = {"conf.spark.sql.shuffle.partitions": "200",
                "conf.spark.executor.pyspark.memory": "512m",
                "driver.memory": "2g", "driver.memoryOverhead": "512m",
                "executor.memory": "4g", "executor.memoryOverhead": "1g",
                "executor.cores": "4", "executor.instances": 3, "driver.cores": 2,
                "env.JDBC_NUM_PARTITIONS": 8}
    out = template.apply(_manifest(), "orders-abc-t2", settings)
    spec = out["spec"]
    assert out["metadata"] == {"name": "orders-abc-t2", "namespace": "spark-jobs"}
    assert spec["sparkConf"] == {"spark.sql.shuffle.partitions": "200",
                                 "spark.executor.pyspark.memory": "512m"}
    assert (spec["driver"]["memory"], spec["driver"]["memoryOverhead"], spec["driver"]["cores"]) \
        == ("2g", "512m", 2)
    assert spec["executor"] == {"cores": 4, "instances": 3, "memory": "4g",
                                     "memoryOverhead": "1g",
                                     "env": [{"name": "JDBC_NUM_PARTITIONS", "value": "8"}]}
    assert spec["driver"]["env"] == [{"name": "JDBC_NUM_PARTITIONS", "value": "8"}]
    assert spec["driver"]["serviceAccount"] == "spark"           # the rest is untouched
    assert spec["arguments"] == ["--date", "2026-12-14"]


def test_what_was_applied_is_what_the_classifier_reads_back():
    """The next failure is judged from the CR; the value it reads must be the override."""
    settings = {"executor.memory": "4g", "driver.memoryOverhead": "512m",
                "conf.spark.sql.shuffle.partitions": "200", "env.JDBC_NUM_PARTITIONS": "8"}
    cfg = config_of(template.apply(_manifest(), "orders-abc-t2", settings)["spec"])
    for path, value in settings.items():
        assert str(current_value(path, cfg)) == value


def test_the_template_itself_is_not_changed():
    manifest = _manifest()
    template.apply(manifest, "x", {"executor.memory": "8g"})
    assert manifest["spec"]["executor"]["memory"] == "2g"
    assert manifest["metadata"]["name"] == "orders-daily"


def test_a_missing_section_is_created():
    out = template.apply({"kind": "SparkApplication"}, "x",
                         {"conf.spark.network.timeout": "300s", "executor.memory": "1g"})
    assert out["spec"] == {"sparkConf": {"spark.network.timeout": "300s"},
                           "executor": {"memory": "1g"}}


@pytest.mark.parametrize("path", ["driver.instances", "executor.image", "spec.x", "conf.",
                                  "memory"])
def test_a_path_with_no_place_in_the_manifest_is_refused(path):
    with pytest.raises(ValueError, match="no place"):
        template.apply(_manifest(), "x", {path: "1"})


def test_a_template_is_read_from_a_dict_a_path_or_text():
    from_path = template.load(TEMPLATE)
    assert template.load(str(TEMPLATE)) == from_path == template.load(TEMPLATE.read_text())
    assert template.load(from_path) == from_path and template.load(from_path) is not from_path
    with pytest.raises(ValueError, match="not a SparkApplication"):
        template.load("kind: Pod\n")


def test_renderer_is_a_render_function():
    render = template.renderer(_manifest())
    doc = yaml.safe_load(render("orders", "orders-abc-t1", {"executor.memory": "3g"}))
    assert doc["metadata"]["name"] == "orders-abc-t1" and doc["spec"]["executor"]["memory"] == "3g"


def test_the_operator_renders_a_template_file_with_jinja_and_the_settings(monkeypatch):
    spark = pytest.importorskip("airflow.providers.cncf.kubernetes.operators.spark_kubernetes")
    from remediator import config
    from remediator.adapters import airflow_spark

    submitted = []
    monkeypatch.setattr(spark.SparkKubernetesOperator, "execute",
                        lambda self, context: submitted.append(self.application_file))
    monkeypatch.setattr(core, "overrides_for",
                        lambda run, log: {"executor.memory": "4g",
                                          "conf.spark.sql.shuffle.partitions": "200"})
    monkeypatch.setattr(core, "record_attempt", lambda run, settings, succeeded, log: None)
    monkeypatch.setattr(config, "SPARK_COLLECTOR", "kubernetes")
    op = airflow_spark.RemediatedSparkJob(task_id="run", job="orders", template=TEMPLATE)
    op.execute({"run_id": "r1", "ds": "2026-12-14",
                "ti": types.SimpleNamespace(try_number=2, map_index=-1)})
    doc = yaml.safe_load(submitted[0])
    assert doc["metadata"]["name"] == op.name and op.name.startswith("orders-")
    assert doc["spec"]["arguments"] == ["--date", "2026-12-14"]
    assert doc["spec"]["executor"]["memory"] == "4g"
    assert doc["spec"]["sparkConf"]["spark.sql.shuffle.partitions"] == "200"
    assert doc["spec"]["executor"]["labels"]["remediator/attempt"] == "2"


def test_the_operator_takes_one_of_render_and_template():
    pytest.importorskip("airflow.providers.cncf.kubernetes.operators.spark_kubernetes")
    from remediator.adapters import airflow_spark
    with pytest.raises(ValueError, match="one of"):
        airflow_spark.RemediatedSparkJob(task_id="a", job="orders")
    with pytest.raises(ValueError, match="one of"):
        airflow_spark.RemediatedSparkJob(task_id="b", job="orders", template={},
                                         render=lambda *a: "")
