"""A writer that lost a commit is re-run after a delay, not at once.

On the first cluster run (k3d, 2026-12-09) the two writers that lost were re-run 15
seconds later, lost to the same writer again, and used up their three attempts within a
minute while the winner kept committing for three.
"""
from remediator import core, rules
from remediator.jobtypes.spark import classifier


def test_a_lost_commit_is_rerun_after_the_other_writer_is_done(ruleset):
    retryable, rows = ruleset("commit_conflict")
    sug = rules.choose("commit_conflict", retryable, rows, {"conf": {}, "env": {}},
                       "commit_failed", classifier.current_value)
    assert (sug["action"], sug["delay_s"], sug["jitter_s"]) == ("retry_after", 240, 60)


def test_the_delay_is_spread_per_failure_and_fixed_for_one(world):
    delays = set()
    led = world["ledger"]
    for job in ("writer_a", "writer_b", "writer_c", "writer_d", "writer_e", "writer_f"):
        _, _, d = world["play"](job, "r1", {1: "commit_conflict"})
        assert d.action == "retry_after" and 240 <= d.delay_s <= 300
        assert d.reason == f"retrying as-is after {d.delay_s}s"
        again = core.judge(core.RunIdentity(job, "r1", 1, scheduler="test"), log=lambda m: None,
                           jev_client=None)
        assert again.delay_s == d.delay_s                    # judged twice: the same wait
        delays.add(d.delay_s)
    assert len(delays) > 1                                   # they do not all come back together
    # The failure and the candidate that is scored carry the wait that is used.
    assert [f["delay_s"] for f in led.failures] == [
        c["delay_s"] for c in led.candidates if c["position"] == 1]


def test_jitter_is_bounded_deterministic_and_optional():
    assert rules.jittered_delay(240, None, "a") == rules.jittered_delay(240, 0, "a") == 240
    spread = {rules.jittered_delay(240, 60, f"uid-{i}") for i in range(200)}
    assert min(spread) >= 240 and max(spread) <= 300 and len(spread) > 20
    assert rules.jittered_delay(240, 60, "uid-7") == rules.jittered_delay(240, 60, "uid-7")


def test_a_rule_without_jitter_keeps_its_exact_delay(world):
    _, _, d = world["play"]("orders_daily", "r1", {1: "path_not_found"})
    assert d.delay_s == 600
