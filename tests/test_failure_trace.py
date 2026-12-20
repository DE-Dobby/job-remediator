import unittest

from examples.failure_trace import example
from remediator.failure_trace import trace
from remediator.reprocessing_plan import plan

DAY = "2026-03-04"


def ref(job, day=DAY):
    return dict(job=job, partition=day)


def step(job, *parents):
    return dict(ref(job), requires=list(map(ref, parents)))


def event(job, state="failed", at=1, **fields):
    return dict(dict(ref(job), version="v1", attempt=1, at=at, state=state), **fields)


def check(steps, events, at=10):
    return trace(steps, events, version="v1", as_of=at)


def reasons(result):
    return {s["work"]["job"]: s["reason"] for s in result["stops"]}


class FailureTraceTest(unittest.TestCase):
    def test_example(self):
        group, = example()["groups"]
        self.assertEqual(group["evidence"]["code"], "HTTP_429")
        self.assertEqual(group["affected"][0]["evidence"]["code"], "MISSING_TABLE")
        self.assertEqual([k["job"] for k in group["affected"][1]["path"]],
                         ["python_fetch", "sql_build", "file_export"])

    def test_fanout_merge_and_independent(self):
        steps = [step("api"), step("disk"), step("sql", "api"), step("other")]
        events = [event("api", code="HTTP_429"), event("disk", code="FULL"),
                  event("sql", "upstream_failed", 2), event("other", at=0)]
        for i in range(15):
            name = f"report{i}"
            steps.append(step(name, "sql", "disk"))
            events.append(event(name, "upstream_failed", 3))
        result = check(steps, events)
        self.assertEqual(result, check(steps[::-1], events[::-1] * 2))
        self.assertEqual(result["status"], "complete")
        groups = {g["root"]["job"]: g["affected"] for g in result["groups"]}
        self.assertEqual({k: len(v) for k, v in groups.items()},
                         {"api": 16, "disk": 15, "other": 0})
        self.assertEqual(len(result["order"]), 19)
        self.assertEqual(result["order"][3]["work"]["job"], "sql")
        for root, prefix in [("api", ["api", "sql"]), ("disk", ["disk"])]:
            for item in groups[root]:
                if item["work"]["job"] != "sql":
                    self.assertEqual([r["job"] for r in item["path"]],
                                     prefix + [item["work"]["job"]])

    def test_diamond(self):
        steps = [step("a"), step("b", "a"), step("c", "a"), step("d", "b", "c")]
        group, = check(steps, [event("a")] + [event(j, "upstream_failed") for j in "bcd"])["groups"]
        self.assertEqual(len(group["affected"]), 3)
        self.assertEqual(len(group["edges"]), 4)

    def test_real_rolling_plan(self):
        spec = dict(timezone="UTC", day_start="00:00", available_from="2026-03-01",
                    as_of="2026-03-05", jobs={
                        "a": dict(grain="day", depends_on={}),
                        "b": dict(grain="day", depends_on={"a": {"rolling": 2}})})
        steps = plan(spec, "a", [DAY], "recollect")["steps"]
        events = [event("a"), event("b", "upstream_failed"),
                  event("b", "upstream_failed", partition="2026-03-05")]
        result = check(steps, events)
        self.assertEqual(len(result["groups"][0]["affected"]), 2)
        self.assertTrue(result["order"][-1]["held"])
        events.extend(event("a", "success", partition=f"2026-03-0{i}") for i in (3, 5))
        self.assertEqual(check(steps, events)["status"], "complete")

    def test_rerun_and_late_delivery(self):
        steps = [step("a"), step("b", "a")]
        events = [event("a", seen_at=8), event("b", "upstream_failed", 2),
                  event("a", "success", 3, attempt=2, seen_at=7)]
        self.assertFalse(check(steps, events)["groups"])
        self.assertEqual(reasons(check(steps, events))["b"], "newer_input_observation")
        self.assertEqual(reasons(check(steps, events, 6))["a"], "missing_observation")
        events.append(event("b", "success", 4, attempt=2))
        self.assertEqual(check(steps, events)["status"], "complete")

    def test_stale_or_conflicting(self):
        steps = [step("a"), step("b", "a")]
        self.assertEqual(reasons(check(steps, [event("a", at=3), event("b")]))["b"],
                         "newer_input_observation")
        for second in [event("a", "success"), event("a", at=0, attempt=2)]:
            result = check(steps, [event("a"), second, event("b")])
            self.assertFalse(result["groups"])
            self.assertEqual(reasons(result)["a"], "conflicting_attempts")

    def test_no_guessing(self):
        for fields in [dict(partition="2026-03-05"), dict(version="v2"),
                       dict(state="skipped"), dict(state="not_arrived")]:
            result = check([step("a"), step("b", "a")], [event("a", **fields), event("b")])
            self.assertFalse(result["groups"])
            self.assertEqual(result["status"], "partial")
        self.assertEqual(check([step("a")], [event("a", partition="2026-02-30")])["status"],
                         "unknown")

    def test_incomplete_and_cycle(self):
        steps = [step("a", "b"), step("b", "a"), step("c", "b"), step("d"),
                 ref("e"), step("f", "g")]
        result = check(steps, [event(j) for j in "abcdefg"])
        self.assertEqual([g["root"]["job"] for g in result["groups"]], ["d"])
        self.assertIn("cycle", reasons(result).values())
        self.assertEqual(reasons(result)["e"], "missing_requires")
        self.assertEqual(reasons(result)["g"], "missing_step")

    def test_local_error_not_suppressed(self):
        result = check([step("a"), step("b", "a")],
                       [event("a"), event("b", kind="local", code="SYNTAX")])
        self.assertEqual(len(result["groups"]), 2)
        self.assertTrue(result["order"][1]["held"])

    def test_same_hour_two_versions(self):
        hour = DAY + "T05"
        source = dict(ref("a", hour), version="v2")
        steps = [dict(source, requires=[]), dict(ref("a", hour), requires=[]),
                 dict(ref("b", hour), requires=[source])]
        events = [event("a", partition=hour), event("a", partition=hour, version="v2"),
                  event("b", "upstream_failed", partition=hour)]
        groups = check(steps, events)["groups"]
        self.assertEqual({g["root"]["version"]: len(g["affected"]) for g in groups},
                         {"v1": 0, "v2": 1})

    def test_ambiguous_and_unexplained(self):
        steps = [step("a"), step("b", "a")]
        result = check(steps, [event("a"), event("b")])
        self.assertEqual(reasons(result)["b"], "ambiguous_failure")
        self.assertFalse(result["groups"][0]["affected"])
        result = check(steps, [event("a", "success"), event("b", "upstream_failed")])
        self.assertEqual(reasons(result)["b"], "no_observed_blocker")
        self.assertEqual(result["stops"][0]["input_evidence"][0]["state"], "success")
