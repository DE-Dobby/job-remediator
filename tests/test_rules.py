"""suggest(): one lever, one step. choose() is the part without the database."""
import pytest

from remediator import rules
from remediator.jobtypes.spark.classifier import classify, current_value


def suggest(ruleset, error_code, cfg, mode=None):
    retryable, rows = ruleset(error_code)
    return rules.choose(error_code, retryable, rows, cfg, mode, current_value)


# job -> (target_path, from, to) of the first judgment
FIRST_STEP = {
    "udf_oom_killed": ("conf.spark.sql.execution.arrow.maxBytesPerBatch", "1g", "256m"),
    "udf_pyspark_memory": ("conf.spark.executor.pyspark.memory", "256m", "512m"),
    "jdbc_single_partition": ("env.JDBC_NUM_PARTITIONS", "1", "4"),
    "skew_agg": ("conf.spark.sql.shuffle.partitions", "8", "200"),
    "driver_broadcast": ("driver.memory", "1g", "1536m"),
}


@pytest.mark.parametrize("job", FIRST_STEP)
def test_reproduction_jobs_first_step(evidence, ruleset, job):
    ev = evidence(job)
    cls = classify(ev)
    sug = suggest(ruleset, cls["error_code"], ev["config"], cls["failure_mode"])
    assert (sug["suggest_path"], sug["suggest_from"], sug["suggest_to"]) == FIRST_STEP[job]


def test_non_retryable_gets_no_suggestion(evidence, ruleset):
    ev = evidence("ansi_error")
    sug = suggest(ruleset, classify(ev)["error_code"], ev["config"])
    assert "suggest_path" not in sug
    assert "retryable=false" in sug["no_suggest_reason"]


def test_each_judgment_moves_one_step_until_the_ceiling(evidence, ruleset):
    cfg = evidence("skew_agg")["config"]
    seen = []
    while True:
        sug = suggest(ruleset, "heap", cfg)
        if "suggest_path" not in sug:
            break
        seen.append(sug["suggest_to"])
        cfg["executor_memory"] = sug["suggest_to"]
    assert seen == ["1g", "1280m", "1536m"]
    assert sug["no_suggest_reason"] == "executor.memory has reached its ceiling of 1536m"


def test_down_lever_steps_down(evidence, ruleset):
    cfg = evidence("udf_oom_killed")["config"]
    cfg["conf"]["spark.sql.execution.arrow.maxBytesPerBatch"] = "256m"
    sug = suggest(ruleset, "python_mem", cfg, "container_sigkill")
    assert (sug["suggest_to"], sug["direction"]) == ("64m", "down")


def test_value_between_steps_moves_to_the_next_one_in_direction(evidence, ruleset):
    cfg = evidence("skew_agg")["config"]
    cfg["executor_memory"] = "800m"
    assert suggest(ruleset, "heap", cfg)["suggest_to"] == "1g"
    cfg["conf"]["spark.sql.execution.arrow.maxBytesPerBatch"] = "128m"
    assert suggest(ruleset, "python_mem", cfg)["suggest_to"] == "64m"


def test_value_past_every_step_is_refused(evidence, ruleset):
    cfg = evidence("skew_agg")["config"]
    cfg["executor_memory"] = "4g"
    assert "outside the configured steps" in suggest(ruleset, "heap", cfg)["no_suggest_reason"]


def test_unset_knob_starts_from_step_default(evidence, ruleset):
    cfg = evidence("skew_agg")["config"]
    del cfg["conf"]["spark.sql.shuffle.partitions"]
    sug = suggest(ruleset, "skew_partition", cfg)
    assert (sug["suggest_from"], sug["suggest_to"]) == ("200", "400")


def test_unset_knob_without_default_takes_the_first_step(evidence, ruleset):
    cfg = evidence("jdbc_single_partition")["config"]          # no memoryOverhead
    sug = suggest(ruleset, "jvm_overhead", cfg)
    assert (sug["suggest_from"], sug["suggest_to"]) == ("unset", "384m")


def test_mode_condition_picks_the_batch_lever_over_pyspark_memory(evidence, ruleset):
    cfg = evidence("udf_pyspark_memory")["config"]             # declares pyspark.memory
    assert (suggest(ruleset, "python_mem", cfg, "rlimit_memoryerror")["suggest_path"]
            == "conf.spark.executor.pyspark.memory")
    assert (suggest(ruleset, "python_mem", cfg, "arrow_alloc")["suggest_path"]
            == "conf.spark.sql.execution.arrow.maxBytesPerBatch")


def test_lever_is_not_applied_to_a_job_that_never_declared_it(evidence, ruleset):
    cfg = evidence("skew_agg")["config"]                       # no JDBC_NUM_PARTITIONS
    sug = suggest(ruleset, "jdbc_partition", cfg)
    assert sug["no_suggest_reason"] == ("jdbc_partition rule conditions unmet "
                                        "(needs: env_set:JDBC_NUM_PARTITIONS)")


def test_error_code_without_rules(evidence):
    sug = rules.choose("brand_new", None, [], evidence("skew_agg")["config"], None, current_value)
    assert sug["no_suggest_reason"] == "no remediation rule is registered for brand_new"


def test_condition_forms(evidence):
    cfg = evidence("udf_pyspark_memory")["config"]
    ok = lambda cond, mode=None: rules.condition_ok(cond, cfg, mode, current_value)
    assert ok(None)
    assert ok("conf_set:spark.executor.pyspark.memory") and not ok("conf_set:spark.nope")
    assert ok("env_set:AWS_REGION") and not ok("env_set:NOPE")
    assert ok("unset:driver.memoryOverhead") and not ok("unset:executor.memoryOverhead")
    assert ok("mode:x", "x") and not ok("mode:x", "y")
    assert not ok("something_else:1")


@pytest.mark.parametrize("text,value", [
    ("512m", 512 * 2**20), ("1g", 2**30), ("200", 200.0), ("-1", -1.0),
    ("120s", 120), ("250ms", 0.25), (None, None), ("abc", None),
])
def test_num(text, value):
    assert rules._num(text) == value


def test_current_value_paths(evidence):
    cfg = evidence("udf_oom_killed")["config"]
    assert current_value("executor.memory", cfg) == "1g"
    assert current_value("executor.memoryOverhead", cfg) == "384m"
    assert current_value("driver.memory", cfg) == "1g"
    assert current_value("conf.spark.sql.execution.arrow.maxBytesPerBatch", cfg) == "1g"
    assert current_value("env.AWS_REGION", cfg) == "us-east-1"
    assert current_value("conf.spark.nope", cfg) is None
