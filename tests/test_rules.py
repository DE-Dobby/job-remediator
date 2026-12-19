"""suggest(): one lever, one step. choose() is the part without the database."""
import pytest

from remediator import rules
from remediator.jobtypes.spark.classifier import classify, current_value, default_value


def suggest(ruleset, error_code, cfg, mode=None):
    retryable, rows = ruleset(error_code)
    return rules.choose(error_code, retryable, rows, cfg, mode, current_value)


# job -> (target_path, from, to) of the first judgment
FIRST_STEP = {
    "udf_oom_killed": ("conf.spark.sql.execution.arrow.maxBytesPerBatch", "1g", "256m"),
    "udf_pyspark_memory": ("conf.spark.executor.pyspark.memory", "256m", "512m"),
    "jdbc_single_partition": ("env.JDBC_NUM_PARTITIONS", "1", "4"),
    # one hot key (60% of the rows): more partitions cannot split it, so the heap goes first
    "skew_agg": ("executor.memory", "640m", "1280m"),
    "driver_broadcast": ("driver.memory", "1g", "2g"),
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
    assert "suggest_path" not in sug and sug["action"] == "escalate"
    assert "needs a human" in sug["no_suggest_reason"]


def test_every_suggestion_names_its_action(evidence, ruleset):
    cfg = evidence("skew_agg")["config"]
    assert suggest(ruleset, "heap", cfg)["action"] == "adjust"
    assert suggest(ruleset, "unknown", cfg)["action"] == "escalate"
    cfg["executor_memory"] = "64g"                             # at the ceiling
    assert suggest(ruleset, "heap", cfg)["action"] == "escalate"
    assert suggest(ruleset, "jdbc_partition", cfg)["action"] == "escalate"   # unmet
    assert rules.choose("brand_new", None, [], cfg, None, current_value)["action"] == "escalate"


def _rule(action, **kw):
    return {"rule_id": 7, "condition": None, "action": action, "target_path": None,
            "direction": None, "steps": None, "step_default": None, "delay_s": None,
            "max_retries": None, **kw}


def test_retry_rules_change_nothing(evidence):
    cfg = evidence("skew_agg")["config"]
    choose = lambda *rows, retryable=True: rules.choose(
        "x", retryable, list(rows), cfg, "m", current_value)
    assert choose(_rule("retry")) == {"action": "retry", "rule_id": 7, "max_retries": None}
    assert choose(_rule("retry_after", delay_s=300, max_retries=1)) == {
        "action": "retry_after", "rule_id": 7, "max_retries": 1, "delay_s": 300}
    assert choose(_rule("escalate")) == {
        "action": "escalate", "rule_id": 7,
        "no_suggest_reason": "x is not re-run: no setting or retry fixes it, "
                             "it needs a human (escalate)"}
    # Conditions pick between kinds like they pick between levers.
    picked = choose(_rule("escalate", condition="mode:other"), _rule("retry", rule_id=8))
    assert (picked["action"], picked["rule_id"]) == ("retry", 8)
    picked = choose(_rule("escalate", condition="mode:m"), _rule("retry", rule_id=8))
    assert picked["action"] == "escalate"


def test_retryable_false_overrides_a_retry_or_adjust_rule(evidence, ruleset):
    cfg = evidence("skew_agg")["config"]
    for rows in ([_rule("retry")], ruleset("heap")[1]):
        sug = rules.choose("x", False, rows, cfg, None, current_value)
        assert sug == {"action": "escalate", "no_suggest_reason":
                       "x cannot be fixed by configuration or a re-run (retryable=false)"}


def test_each_judgment_moves_one_step_until_the_ceiling(evidence, ruleset):
    cfg = evidence("skew_agg")["config"]                       # executor.memory 640m
    retryable, rows = ruleset("heap")
    seen = []
    while True:
        sug = rules.choose("heap", retryable, rows, cfg, None, current_value,
                           originals={"executor.memory": "640m"} if seen else None)
        if "suggest_path" not in sug:
            break
        assert sug["original"] == "640m"
        seen.append(sug["suggest_to"])
        cfg["executor_memory"] = sug["suggest_to"]
    assert seen == ["1280m", "2560m"]
    assert sug["no_suggest_reason"] == ("executor.memory has reached its ceiling of 2560m "
                                        "(4 times its original 640m)")


def test_fixed_steps_still_end_at_their_last_value(evidence, ruleset):
    cfg = evidence("skew_agg")["config"]
    key, seen = "spark.kryoserializer.buffer.max", []
    while True:
        sug = suggest(ruleset, "serializer_buffer", cfg)
        if "suggest_path" not in sug:
            break
        seen.append((sug["suggest_from"], sug["suggest_to"]))
        cfg["conf"][key] = sug["suggest_to"]
    assert seen == [("64m", "128m"), ("128m", "256m"), ("256m", "512m")]   # stays under 2GB
    assert sug["no_suggest_reason"] == f"conf.{key} has reached its ceiling of 512m"


def test_down_lever_steps_down(evidence, ruleset):
    cfg = evidence("udf_oom_killed")["config"]
    cfg["conf"]["spark.sql.execution.arrow.maxBytesPerBatch"] = "256m"
    sug = suggest(ruleset, "python_mem", cfg, "container_sigkill")
    assert (sug["suggest_to"], sug["direction"]) == ("64m", "down")


def test_value_between_steps_moves_to_the_next_one_in_direction(evidence, ruleset):
    cfg = evidence("skew_agg")["config"]
    cfg["conf"]["spark.network.timeout"] = "200s"
    assert suggest(ruleset, "executor_lost", cfg)["suggest_to"] == "300s"
    cfg["conf"]["spark.sql.execution.arrow.maxBytesPerBatch"] = "128m"
    assert suggest(ruleset, "python_mem", cfg)["suggest_to"] == "64m"


def test_value_past_every_fixed_step_is_refused(evidence, ruleset):
    cfg = evidence("skew_agg")["config"]
    cfg["conf"]["spark.network.timeout"] = "900s"
    assert ("outside the configured steps"
            in suggest(ruleset, "executor_lost", cfg)["no_suggest_reason"])


def test_a_job_of_any_size_has_a_next_step(evidence, ruleset):
    """The fixed memory steps ended at 1536m, so an 8g executor was escalated."""
    cfg = evidence("skew_agg")["config"]
    cfg["executor_memory"] = "8g"
    sug = suggest(ruleset, "heap", cfg)
    assert (sug["action"], sug["suggest_from"], sug["suggest_to"], sug["original"]) == (
        "adjust", "8g", "16g", "8g")


def test_unset_knob_starts_from_step_default(evidence, ruleset):
    cfg = evidence("skew_agg")["config"]
    del cfg["conf"]["spark.sql.shuffle.partitions"]
    sug = suggest(ruleset, "skew_partition", cfg)
    assert (sug["suggest_from"], sug["suggest_to"]) == ("200", "400")


def test_unset_overhead_starts_from_what_spark_gave_it(evidence, ruleset):
    cfg = evidence("jdbc_single_partition")["config"]          # Python, 1g, no memoryOverhead
    sug = suggest(ruleset, "jvm_overhead", cfg)                # the rule's step_default
    assert (sug["suggest_from"], sug["suggest_to"]) == ("384m", "768m")
    retryable, rows = ruleset("jvm_overhead")                  # Spark's own default: 0.4 x 1g
    sug = rules.choose("jvm_overhead", retryable, rows, cfg, None, current_value, default_value)
    assert (sug["suggest_from"], sug["suggest_to"]) == ("409m", "896m")


def test_unset_knob_without_any_default_takes_the_first_fixed_step(evidence):
    cfg = evidence("skew_agg")["config"]
    rule = {"rule_id": 1, "condition": None, "action": "adjust", "target_path": "conf.spark.x",
            "direction": "up", "steps": ["2", "4"], "step_default": None}
    sug = rules.choose("x", True, [rule], cfg, None, current_value)
    assert (sug["suggest_from"], sug["suggest_to"], sug["original"]) == ("unset", "2", None)
    sug = rules.choose("x", True, [{**rule, "steps": None, "step_by": {"factor": 2}}], cfg,
                       None, current_value)
    assert sug["no_suggest_reason"] == ("conf.spark.x is not set and the rule has no "
                                        "step_default to step from")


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


# ---------------------------------------------------------------- moved settings, fall-through

def _up(path, condition=None, rule_id=7, **kw):
    return _rule("adjust", rule_id=rule_id, condition=condition, target_path=path,
                 direction="up", step_by={"factor": 2}, **kw)


def test_a_rule_for_a_setting_already_moved_gives_way_to_the_next(evidence):
    """not_moved:<path> is true until a judgment of this job changed that setting."""
    cfg = evidence("skew_agg")["config"]
    parts = "conf.spark.sql.shuffle.partitions"
    rows = [_up(parts, f"not_moved:{parts}", 1), _up("executor.memory", None, 2)]
    choose = lambda tried, **kw: rules.choose("x", True, rows, cfg, None, current_value,
                                              tried=tried, **kw)
    assert choose(set())["suggest_path"] == parts
    assert choose({"driver.memory"})["suggest_path"] == parts
    assert choose({parts})["suggest_path"] == "executor.memory"
    # a value kept from an earlier run is an original, not a try: the lever still applies
    assert choose(set(), originals={parts: "8"})["suggest_path"] == parts


def test_conditions_can_be_joined(evidence):
    cfg = evidence("skew_agg")["config"]
    rows = [_up("driver.memory", "mode:a&mode:b", 1), _up("executor.memory", None, 2)]
    assert rules.choose("x", True, rows, cfg, "a", current_value)["suggest_path"] == "executor.memory"
    rows[0]["condition"] = "mode:a&not_moved:driver.memory"
    assert rules.choose("x", True, rows, cfg, "a", current_value)["suggest_path"] == "driver.memory"
    assert (rules.choose("x", True, rows, cfg, "a", current_value,
                         tried={"driver.memory"})["suggest_path"] == "executor.memory")


def test_a_lever_at_its_end_escalates_unless_the_rule_falls_through(evidence):
    cfg = evidence("skew_agg")["config"]
    capped = lambda **kw: _rule("adjust", rule_id=1, target_path="executor.memory",
                                direction="up", step_by={"factor": 2, "ceiling": "1g"}, **kw)
    cfg = {**cfg, "executor_memory": "1g"}
    nxt = _up("driver.memory", None, 2)
    stop = rules.choose("x", True, [capped(), nxt], cfg, None, current_value)
    assert stop["action"] == "escalate" and "ceiling" in stop["no_suggest_reason"]
    go = rules.choose("x", True, [capped(fall_through=True), nxt], cfg, None, current_value)
    assert (go["action"], go["suggest_path"]) == ("adjust", "driver.memory")
    # with nothing after it the first lever's reason is what is reported
    last = rules.choose("x", True, [capped(fall_through=True)], cfg, None, current_value)
    assert last["action"] == "escalate" and "ceiling" in last["no_suggest_reason"]


# ---------------------------------------------------------------- the seeded rules of the validation

def _seeded(ruleset, code, cfg, mode, **kw):
    retryable, rows = ruleset(code)
    return rules.choose(code, retryable, rows, cfg, mode, current_value, **kw)


def _without(cfg, key):
    return {**cfg, "conf": {k: v for k, v in cfg["conf"].items() if k != key}}


def test_a_result_size_failure_raises_the_limit_not_the_driver_heap(evidence, ruleset):
    cfg = _without(evidence("driver_broadcast")["config"], "spark.driver.maxResultSize")
    sug = _seeded(ruleset, "driver", cfg, "max_result_size")
    assert (sug["suggest_path"], sug["suggest_from"], sug["suggest_to"]) == (
        "conf.spark.driver.maxResultSize", "1g", "2g")
    cfg = {**cfg, "conf": {**cfg["conf"], "spark.driver.maxResultSize": "2g"}}
    assert _seeded(ruleset, "driver", cfg, "max_result_size")["suggest_to"] == "4g"


def test_an_unlimited_result_size_is_not_a_lever(evidence, ruleset):
    cfg = evidence("driver_broadcast")["config"]
    assert cfg["conf"]["spark.driver.maxResultSize"] == "0"
    assert _seeded(ruleset, "driver", cfg, "max_result_size")["suggest_path"] == "driver.memory"


def test_the_result_size_limit_is_never_raised_to_unlimited(evidence, ruleset):
    cfg = _without(evidence("driver_broadcast")["config"], "spark.driver.maxResultSize")
    cfg = {**cfg, "conf": {**cfg["conf"], "spark.driver.maxResultSize": "8g"}}
    assert _seeded(ruleset, "driver", cfg, "max_result_size")["suggest_to"] == "16g"
    cfg = {**cfg, "conf": {**cfg["conf"], "spark.driver.maxResultSize": "16g"}}
    sug = _seeded(ruleset, "driver", cfg, "max_result_size")       # no step left: the heap
    assert sug["suggest_path"] == "driver.memory"


def test_a_driver_failure_that_is_not_a_result_size_one_still_raises_the_heap(evidence, ruleset):
    cfg = evidence("driver_broadcast")["config"]
    cfg = {**cfg, "conf": {k: v for k, v in cfg["conf"].items()
                           if k != "spark.sql.autoBroadcastJoinThreshold"}}
    assert _seeded(ruleset, "driver", cfg, "driver_heap")["suggest_path"] == "driver.memory"


def test_a_hot_key_raises_the_heap_first_and_other_skew_the_partitions(evidence, ruleset):
    cfg = evidence("skew_agg")["config"]
    assert (_seeded(ruleset, "skew_partition", cfg, "skew_hot_key")["suggest_path"]
            == "executor.memory")
    assert (_seeded(ruleset, "skew_partition", cfg, "partitions_too_few")["suggest_path"]
            == "conf.spark.sql.shuffle.partitions")
    moved = {"conf.spark.sql.shuffle.partitions"}
    assert (_seeded(ruleset, "skew_partition", cfg, "partitions_too_few",
                    tried=moved)["suggest_path"] == "executor.memory")
