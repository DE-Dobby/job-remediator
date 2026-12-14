"""Relative steps (step_by): a step from the value the job runs with, with its caps, and
the step back toward the original. The reproduction jobs must still reach the values
that fixed them on the cluster."""
import pytest

from remediator import candidates, rules
from remediator.jobtypes.spark.classifier import classify, current_value, default_value

MEMORY = {"factor": 1.5, "round": "256m", "max_factor": 4, "ceiling": "64g"}
PARTITIONS = {"factor": 2, "at_least": "200", "max_factor": 8, "ceiling": "20000"}


def walk(spec, start, original=None):
    """Every value step_up gives from `start`, and why it ends."""
    seen, value = [], start
    while True:
        nxt, why = rules.step_up(spec, value, original or start)
        if nxt is None:
            return seen, why
        seen.append(nxt)
        value = nxt


def test_an_8g_executor_steps_by_half_up_to_four_times_its_size():
    assert walk(MEMORY, "8g") == (
        ["12g", "18g", "27g", "32g"],
        "has reached its ceiling of 32g (4 times its original 8g)")


def test_the_absolute_ceiling_ends_a_large_job_first():
    assert walk(MEMORY, "24g") == (
        ["36g", "54g", "64g"], "has reached its ceiling of 64g (the rule's ceiling)")
    # A job already past the ceiling is never stepped down to it.
    assert rules.step_up(MEMORY, "100g")[0] is None


def test_the_cap_is_counted_from_the_original_not_from_the_current_value():
    assert rules.step_up(MEMORY, "27g", "8g")[0] == "32g"
    assert rules.step_up(MEMORY, "27g")[0] == "41g"            # 40.5g; whole GiB from 8g up


@pytest.mark.parametrize("spec,cur,nxt", [
    (MEMORY, "640m", "1g"),                 # 960m, rounded up to 256m
    (MEMORY, "1g", "1536m"),
    (MEMORY, "3g", "4608m"),                # not whole GiB: written in MiB
    (MEMORY, "6g", "9g"),
    (MEMORY, "9g", "14g"),                  # 13.5g: whole GiB from 8g up
    (MEMORY, "2048", "3g"),                 # a bare number is MiB for a memory rule
    ({"factor": 2, "round": "128m"}, "409m", "896m"),
    ({"factor": 2}, "100m", "200m"),        # no round: whole MiB
    (PARTITIONS, "2", "200"),               # far under at_least: there in one step
    (PARTITIONS, "8", "200"),
    (PARTITIONS, "200", "400"),
    (PARTITIONS, "3000", "6000"),
    ({"add": 3, "ceiling": 10}, "3", "6"),
    ({"add": 3, "ceiling": 10}, "9", "10"),
    ({"add": "512m"}, "1g", "1536m"),
    ({"factor": 1.5}, "7", "11"),           # counts are rounded up to whole numbers
    ({"factor": 2, "ceiling": "600s"}, "120s", "240s"),
])
def test_step_up(spec, cur, nxt):
    assert rules.step_up(spec, cur) == (nxt, None)


def test_at_least_is_where_max_factor_counts_from_for_a_small_job():
    assert walk(PARTITIONS, "2") == (
        ["200", "400", "800", "1600"],
        "has reached its ceiling of 1600 (8 times the rule's at_least 200)")


@pytest.mark.parametrize("spec,cur,why", [
    ({"factor": 1}, "1g", "step_by needs a factor above 1"),
    ({"factor": 2, "add": 1}, "1g", "step_by needs a factor above 1"),
    ({}, "1g", "step_by needs a factor above 1"),
    ({"factor": 2}, "abc", "cannot be read as a number"),
    ({"add": 1, "ceiling": 4}, "4", "has reached its ceiling of 4"),
])
def test_a_step_that_cannot_be_taken_says_why(spec, cur, why):
    nxt, reason = rules.step_up(spec, cur)
    assert nxt is None and why in reason


@pytest.mark.parametrize("rule,value,original,back", [
    ({"step_by": MEMORY}, "1g", "640m", "640m"),        # 682m would pass 640m's own step
    ({"step_by": MEMORY}, "1536m", "640m", "1g"),
    ({"step_by": MEMORY}, "18g", "8g", "12g"),
    ({"step_by": MEMORY}, "12g", "8g", "8g"),
    ({"step_by": MEMORY}, "8g", "8g", None),            # already there
    ({"step_by": MEMORY}, "8g", None, None),            # nowhere known to go back to
    ({"step_by": MEMORY}, "4g", "8g", None),            # not above the original
    ({"step_by": PARTITIONS}, "400", "8", "200"),
    ({"step_by": PARTITIONS}, "200", "8", "8"),         # under at_least only the original is left
    ({"step_by": {"add": 3}}, "9", "3", "6"),
    ({"steps": ["64m", "128m", "256m", "512m"], "direction": "up"}, "256m", "64m", "128m"),
    ({"steps": ["64m", "128m", "256m", "512m"], "direction": "up"}, "128m", "64m", "64m"),
    ({"steps": ["1g", "256m", "64m", "16m"], "direction": "down"}, "64m", "1g", "256m"),
    ({"steps": ["1g", "256m", "64m", "16m"], "direction": "down"}, "256m", "1g", "1g"),
    ({"steps": ["1g", "256m", "64m", "16m"], "direction": "down"}, "1g", "64m", None),
])
def test_step_back(rule, value, original, back):
    assert rules.step_back(rule, value, original) == back


# What fixed each reproduction job on the cluster (docs/limitations.md, the seed's
# comments), and the value the rule now gives it from the job's own setting.
FIXED_BY = {
    "skew_agg": ("heap", "executor.memory", "640m", "1g"),
    "driver_broadcast": ("driver", "driver.memory", "1g", "1536m"),
    "udf_pyspark_memory": ("python_mem", "conf.spark.executor.pyspark.memory", "256m", "512m"),
    "few_partitions": ("skew_partition", "conf.spark.sql.shuffle.partitions", "2", "200"),
    "udf_oom_killed": ("python_mem", "conf.spark.sql.execution.arrow.maxBytesPerBatch",
                       "1g", "256m"),
    "jdbc_single_partition": ("jdbc_partition", "env.JDBC_NUM_PARTITIONS", "1", "4"),
}


@pytest.mark.parametrize("job", FIXED_BY)
def test_reproduction_jobs_still_reach_what_fixed_them(evidence, ruleset, job):
    ev = evidence(job)
    cls = classify(ev)
    code, path, start, fixed = FIXED_BY[job]
    if job == "skew_agg":               # its fixture is labelled by task times (limitations.md)
        cls = {"error_code": "heap", "failure_mode": None}
    assert cls["error_code"] == code
    retryable, rows = ruleset(code)
    sug = rules.choose(code, retryable, rows, ev["config"], cls["failure_mode"], current_value,
                       default_value)
    assert (sug["suggest_path"], sug["suggest_from"], sug["suggest_to"]) == (path, start, fixed)


def test_the_old_fixed_values_are_still_reached_from_the_reproduction_sizes():
    """The seed's old ceilings: pyspark.memory 1g, partitions 800, both within two steps."""
    pyspark = {"factor": 2, "round": "128m", "max_factor": 4, "ceiling": "16g"}
    assert walk(pyspark, "256m")[0] == ["512m", "1g"]
    assert walk(PARTITIONS, "8")[0][:3] == ["200", "400", "800"]
    overhead = {"factor": 1.5, "round": "128m", "at_least": "512m", "max_factor": 4,
                "ceiling": "16g"}
    assert walk(overhead, "256m")[0][:2] == ["512m", "768m"]   # 768m held the writers' driver


def test_a_relative_rule_has_a_ladder_position_for_the_judge():
    c = {"kind": "adjust", "from_value": "1g", "to_value": "1536m", "original_value": "640m",
         "rule_snapshot": {"step_by": MEMORY}}
    assert candidates.ladder(c) == {"step": 2, "steps": 4, "steps_left_after": 2}
    assert candidates.ladder({**c, "to_value": "2g"}) is None           # not one of its steps
    del c["original_value"]                                   # a stored row: from its from_value
    assert candidates.ladder(c) == {"step": 1, "steps": 4, "steps_left_after": 3}
