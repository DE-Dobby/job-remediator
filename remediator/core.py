"""The scheduler-neutral core: judge a failed attempt and decide what happens next:
re-run with one changed setting, re-run as-is (now or after a delay), or stop and leave
the failure for a human.

A scheduler adapter needs three calls, all keyed by a RunIdentity:

    overrides_for(run)                    before submitting: the settings to apply
    record_attempt(run, settings, ok)     after the attempt ended
    judge(run) -> Decision                after a failure: what to do next, and why

Nothing here imports a scheduler. What depends on the kind of job (where its record
is, how to read and classify its evidence) sits behind jobtypes.JobType.
"""
from __future__ import annotations

import dataclasses
from typing import Callable

from remediator import config, jobtypes, ledger, rules
from remediator.errors import JobNotFound


@dataclasses.dataclass(frozen=True)
class RunIdentity:
    """One attempt of one scheduled run of a job, in terms any scheduler can fill in.

    Attributes:
        job: stable job name; overrides and history are kept per job.
        run_key: groups the attempts of one scheduled run (Airflow: the DAG run id).
        attempt: attempt number within that run, starting at 1.
        job_type: which jobtypes.JobType handles the job.
        job_kind: 'batch' or 'streaming'. Only batch is handled today.
        scheduler: who submitted it; stored with the run.
    """

    job: str
    run_key: str
    attempt: int
    job_type: str = "spark"
    job_kind: str = "batch"
    scheduler: str = "manual"


@dataclasses.dataclass(frozen=True)
class Decision:
    """The outcome of judging one failed attempt.

    Attributes:
        retry: True to run another attempt; False exactly when action is 'escalate'.
        reason: why it stops, or a note on how it retries.
        error_code: the classification, if the failure was found.
        failure_id: the stored failure row, if it was stored by this call.
        applied: the one setting this judgment changed, as {target_path: value}.
        action: 'adjust' (re-run with `applied`), 'retry' (re-run as-is),
            'retry_after' (re-run as-is once delay_s has passed) or 'escalate' (do not
            re-run; a human has to look).
        delay_s: seconds the scheduler should wait before the next attempt, for
            'retry_after'. A scheduler that cannot delay one retry uses its own delay.
    """

    retry: bool
    reason: str
    error_code: str | None = None
    failure_id: int | None = None
    applied: dict | None = None
    action: str = rules.ESCALATE
    delay_s: int | None = None

    def __post_init__(self):
        if self.retry and self.action == rules.ESCALATE:       # built without an action
            object.__setattr__(self, "action", rules.ADJUST if self.applied else rules.RETRY)


def _suggest(conn, jt, cls: dict, cfg: dict) -> dict:
    """Ask what to do about the failure. Today the only source is the rule table.

    This is the place a second source (past fixes of the same job, an LLM for failures
    no rule matches) would be consulted.
    """
    return rules.suggest(conn, cls["error_code"], cfg, cls["failure_mode"], jt.current_value)


# ---------------------------------------------------------------- stop conditions

def stop_reason(attempt: int, cls: dict, sug: dict, cfg: dict, prev: dict | None,
                blocked: Callable[[dict, str, str], str | None],
                max_tries: int = config.MAX_TRIES, asis_retries: int = 0,
                max_asis: int = config.MAX_ASIS_RETRIES) -> str | None:
    """Return the reason not to retry, or None to retry.

    Args:
        attempt: the failed attempt's number, starting at 1.
        cls: its classification.
        sug: its suggestion; `action` says which kind.
        cfg: the config snapshot it ran with.
        prev: classification and suggestion of the previous attempt in this run.
        blocked: the job type's check that the suggested value can run at all.
        max_tries: attempts allowed per run, the first one included.
        asis_retries: how many earlier attempts of this run were re-run unchanged.
        max_asis: as-is re-runs allowed per run when the rule sets no max_retries.
    """
    action = sug.get("action") or (rules.ADJUST if "suggest_path" in sug else rules.ESCALATE)
    # Said first: at the attempt cap "needs a human" tells more than "out of attempts".
    if action == rules.ESCALATE:
        return sug.get("no_suggest_reason", "no suggestion")
    if attempt >= max_tries:
        return f"reached the maximum of {max_tries} attempts"
    if action in rules.AS_IS:
        # Nothing changes between as-is attempts, so "no progress" cannot be measured;
        # a count is the only brake. The count is per run, across causes: a run that
        # keeps hitting different transient errors is not healthy either.
        cap = sug.get("max_retries")
        cap = max_asis if cap is None else cap
        if asis_retries >= cap:
            return (f"{cls['error_code']}: already re-run as-is {asis_retries} time(s) "
                    f"in this run (cap {cap}): not transient")
        return None
    why = blocked(cfg, sug["suggest_path"], sug["suggest_to"])
    if why:
        return why
    # A repeated cause is normal: the lever moves one step at a time. Stop only when
    # there is no progress, i.e. the same suggestion comes back.
    if (prev and prev["error_code"] == cls["error_code"]
            and prev["suggest_path"] == sug["suggest_path"]
            and prev["suggest_to"] == sug["suggest_to"]):
        return (f"same cause ({cls['error_code']}) with the same suggestion "
                f"({sug['suggest_path']}={sug['suggest_to']}): no progress")
    return None


# ---------------------------------------------------------------- safety net

def reconcile(conn, run: RunIdentity, log=print) -> int:
    """Collect any failed unit from an earlier attempt of this run that was never judged.

    When the worker dies the scheduler does not ask for a judgment at that moment. The
    unit that attempt submitted survives with nobody having classified it.

    Returns:
        How many failures were picked up.
    """
    jt = jobtypes.get(run.job_type)
    picked = 0
    for t in range(1, run.attempt):
        earlier = dataclasses.replace(run, attempt=t)
        app = jt.find(earlier)
        if not app or ledger.is_stored(conn, app):
            continue
        try:
            ev = jt.collect(app)
            if ev["state"] != "FAILED":
                continue
            cls = jt.classify(ev)
            sug = _suggest(conn, jt, cls, ev["config"])
            ledger.store_failure(conn, ev, cls, sug, earlier, jt.store_details)
            log(f"safety net: picked up attempt {t}'s unjudged failure - {app} -> {cls['error_code']}")
            picked += 1
        except JobNotFound as exc:
            log(f"safety net: could not collect {app} - {exc}")
    return picked


# ---------------------------------------------------------------- the three calls

def overrides_for(run: RunIdentity, log=print) -> dict[str, str]:
    """Return the settings this attempt should be submitted with, as {target_path: value}.

    They are the job's verified overrides (an earlier run succeeded with them) plus
    the ones this run's earlier attempts were judged to need. Before reading them,
    earlier attempts of this run that were never judged are picked up.
    """
    conn = ledger.connect()
    try:
        if run.attempt > 1:
            reconcile(conn, run, log)
        rows = ledger.read_overrides(conn, run.job, run.run_key)
    finally:
        conn.close()
    for o in rows:
        log(f"applying override {o['target_path']}={o['value']} "
            f"(failure_id={o['from_failure_id']}"
            f"{', verified by an earlier run' if o['run_key'] != run.run_key else ''})")
    return {o["target_path"]: o["value"] for o in rows}


def record_attempt(run: RunIdentity, settings: dict[str, str], succeeded: bool,
                   log=print) -> None:
    """Record what an attempt ran with and, if it succeeded, verify its overrides.

    A failed attempt's outcome is filled in by judge(), which has the evidence.

    Args:
        run: the attempt.
        settings: what overrides_for() returned for it.
        succeeded: True if the attempt completed successfully.
    """
    jt = jobtypes.get(run.job_type)
    unit = jt.find(run) or jt.unit_name(run)
    conn = ledger.connect()
    try:
        # The failure this attempt responds to: the newest judgment of this run. An
        # as-is retry writes no override, so the previous attempt's failure is read too.
        parent = max((o["from_failure_id"]
                      for o in ledger.read_overrides(conn, run.job, run.run_key)
                      if o["run_key"] == run.run_key and o["from_failure_id"]), default=None)
        prev = ledger.previous_attempt(conn, run)
        if prev and (prev.get("failure_id") or 0) > (parent or 0):
            parent = prev["failure_id"]
        ledger.start_run(conn, run, unit, settings or None, parent)
        if not succeeded:
            return
        # These settings worked. They now apply to later runs too, until a human folds
        # them into the job. Verified before collecting, so a collection error cannot
        # lose it.
        verified = ledger.mark_overrides_succeeded(conn, run.job, run.run_key)
        if verified:
            log(f"succeeded with {verified} new override(s); kept for later runs")
        ledger.record_run(conn, run, unit, "COMPLETED", *jt.usage(jt.collect(unit)))
    finally:
        conn.close()


def judge(run: RunIdentity, log=print) -> Decision:
    """Judge one failed attempt: collect, classify, suggest, store, decide.

    The suggestion's action is followed unless a stop condition turns it into
    'escalate'. Only 'adjust' writes an override.

    Args:
        run: the failed attempt.
        log: where to write progress lines.
    """
    jt = jobtypes.get(run.job_type)
    app = jt.find(run)
    if not app:
        return Decision(False, f"no {jt.name} job found for {jt.unit_name(run)}")

    ev = jt.collect(app)
    cls = jt.classify(ev)
    conn = ledger.connect()
    try:
        sug = _suggest(conn, jt, cls, ev["config"])
        fid = ledger.store_failure(conn, ev, cls, sug, run, jt.store_details)
        log(f"judged {app} -> {cls['error_code']}"
            f"{'/' + cls['failure_mode'] if cls.get('failure_mode') else ''}"
            f" (failure_id={fid})")

        prev = ledger.previous_attempt(conn, run)
        stop = stop_reason(run.attempt, cls, sug, ev["config"], prev, jt.blocked,
                           asis_retries=ledger.asis_retries(conn, run))
        action = rules.ESCALATE if stop else sug["action"]
        applied = delay_s = None
        if stop:
            reason = stop
            log(f"escalate: {stop}")
        elif action == rules.ADJUST:
            ledger.write_override(conn, run.job, run.run_key,
                                  sug["suggest_path"], sug["suggest_to"], fid)
            applied = {sug["suggest_path"]: sug["suggest_to"]}
            reason = "retrying with the adjustment"
            log(f"override {sug['suggest_path']} "
                f"{sug['suggest_from']} → {sug['suggest_to']}")
        elif action == rules.RETRY_AFTER:
            delay_s = sug["delay_s"]
            reason = f"retrying as-is after {delay_s}s"
            log(reason)
        else:
            reason = "retrying as-is"
            log(reason)

        ledger.record_decision(conn, ev["app_name"], action, reason)
        ledger.record_run(conn, run, app, ev["state"], *jt.usage(ev))
        return Decision(not stop, reason, cls["error_code"], fid, applied, action, delay_s)
    finally:
        conn.close()
