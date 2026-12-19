import json
import subprocess
import sys
import unittest
from pathlib import Path

from examples.reprocessing.verify import cancellation, trials
from remediator.reprocessing_plan import describe, load_spec, plan

ROOT = Path(__file__).resolve().parents[1]
EXAMPLES = ROOT / "examples" / "reprocessing"


class ReprocessingTest(unittest.TestCase):
    def setUp(self):
        self.spec = load_spec(EXAMPLES / "dashboard.json")

    def test_sales(self):
        result = plan(load_spec(EXAMPLES / "sales.json"), "orders", ["2023-12-15"], "corrected")
        daily, monthly = result["steps"]
        self.assertEqual(daily["requires"], [{"job": "orders", "partition": "2023-12-15"}])
        self.assertEqual(monthly["partition"], "2023-12")
        self.assertEqual(len(monthly["requires"]), 31)
        self.assertEqual(result["unaffected_jobs"], ["user_stats", "users"])
        self.assertIn("orders[2023-12-15] -> daily_sales[2023-12-15]", describe(result))

    def test_merge_order_and_existing_inputs(self):
        steps = plan(self.spec, "orders", ["2023-12-31"] * 2, "recollect")["steps"]
        keys = [(s["job"], s["partition"]) for s in steps]
        self.assertEqual(len(keys), len(set(keys)))
        self.assertEqual(keys[0], ("orders", "2023-12-31"))
        self.assertEqual([d for j, d in keys if j == "monthly_sales"], ["2023-12"])
        self.assertEqual([d for j, d in keys if j == "last7"],
                         ["2023-12-31"] + [f"2024-01-0{i}" for i in range(1, 7)])
        for i, step in enumerate(steps):
            for ref in step["requires"]:
                self.assertNotIn((ref["job"], ref["partition"]), keys[i:])
        joined = steps[keys.index(("dashboard", "2023-12-31"))]
        self.assertEqual(len(joined["causes"]), 2)
        self.assertEqual(len(joined["requires"]), 3)
        self.assertIn({"job": "user_stats", "partition": "2023-12-31"}, joined["requires"])

    def test_variable_window_and_leap_month(self):
        self.spec["jobs"]["last7"]["depends_on"]["daily_sales"] = {"rolling": 2}
        steps = plan(self.spec, "orders", ["2024-02-29"], "corrected")["steps"]
        self.assertEqual([s["partition"] for s in steps if s["job"] == "last7"],
                         ["2024-02-29", "2024-03-01"])
        self.assertEqual([len(s["requires"]) for s in steps if s["job"] == "monthly_sales"], [29])

    def test_no_impact(self):
        self.spec["jobs"]["unused"] = {"grain": "day", "depends_on": {}}
        result = plan(self.spec, "unused", ["2024-01-01"], "corrected")
        self.assertEqual(result["status"], "no_impact")
        self.assertEqual(result["steps"], [])

    def test_reject(self):
        for field, value in [("timezone", "Bad/Zone"), ("day_start", "24:00"),
                             ("as_of", "2023-12-25"), ("available_from", "2023-12-02")]:
            self.reject({**self.spec, field: value})
        for period in ("2024-02-30", "2024-04-01", "2023-12-01", "2024-03-31",
                       "2024-03-03..2024-03-02", "2023-12-15T02:00"):
            self.reject(self.spec, period)
        self.reject(self.spec, source="missing")
        self.reject(self.spec, source="daily_sales")
        for mapping in ({"dashboard": "same"}, {"missing": "same"}, {"orders": "month"},
                        {"orders": {"rolling": True}}, {"orders": {"rolling": 0}},
                        {"monthly_sales": "same"}, {"orders": "guess"}):
            self.spec["jobs"]["daily_sales"]["depends_on"] = mapping
            self.reject(self.spec)

    def reject(self, spec, period="2023-12-15", source="orders"):
        result = plan(spec, source, [period], "recollect")
        self.assertEqual(result["status"], "unknown", result)
        self.assertTrue(result["reason"])
        self.assertEqual(result["steps"], [])

    def test_json_cli(self):
        for source, code in [("orders", 0), ("unregistered", 2)]:
            run = subprocess.run([sys.executable, "-m", "remediator.reprocessing_plan",
                                  str(EXAMPLES / "sales.json"), source, "2023-12-15",
                                  "--mode", "corrected", "--json"],
                                 cwd=ROOT, capture_output=True, text=True)
            self.assertEqual(run.returncode, code)
            self.assertEqual(len(json.loads(run.stdout)["steps"]), 2 if not code else 0)

    def test_sql_reference(self):
        for report in trials():
            self.assertTrue(report["keys_equal"] and report["values_equal"], report)
            self.assertEqual(report["changed"], report["runs"])
            for metric in ("missing", "extra", "duplicates", "unnecessary"):
                self.assertEqual(report[metric], 0, report)

    def test_cancelling_deltas(self):
        report = cancellation()
        self.assertEqual(report["missing"], 0)
        self.assertEqual(report["extra"], 12)
        self.assertEqual(report["duplicates"], 0)
        self.assertTrue(report["values_equal"])
