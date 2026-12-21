"""The scheduler-neutral core: judge a failed attempt and decide what happens next:
re-run with one changed setting, re-run as-is (now or after a delay), or stop and leave
the failure for a human.

A scheduler adapter needs three calls, all keyed by a RunIdentity:

    overrides_for(run)                    before submitting: the settings to apply; it
                                          also records the attempt and the decision it
                                          executes
    record_attempt(run, settings, ok)     after the attempt ended
    judge(run) -> Decision                after a failure: what to do next, and why

An attempt the scheduler ended itself, because its deadline passed, is judged with
judge(run, signal="timeout"). Its job may still be running, so one more call follows:

    stop_unit(run)                        stop what the attempt submitted, if it still runs

A further call is for watching a scheduler without steering it:

    observe(run)                          judge and store, return nothing, change nothing

What attempts leave behind where they ran is kept for its evidence and deleted later:

    cleanup(job_type, retention_s)        delete the units of attempts that ended that
                                          long ago and are done with

A setting that worked is kept for the job's later runs, and re-tested: after enough
runs completed with it, or once it has expired, the first attempt of the next run is
submitted with it one step back toward the job's original value (_stepdown).

The rules decide. A model (Jev) only scores the candidates in shadow mode: its answers
are stored and the decision does not read them (docs/ontology.md).

Nothing here imports a scheduler. What depends on the kind of job (where its record
is, how to read and classify its evidence) sits behind jobtypes.JobType.
"""
from __future__ import annotations

import dataclasses
import datetime
import fnmatch
from typing import Callable

from remediator import (_workload, advice, atomic_batch, candidates, commit_check, config, governor, jev, jobtypes,
                        ledger, llm_judge, model, notify, oom_retry, promotion, rules, shadow,
                        verification)
from remediator.graph import context as graph_context
from remediator.errors import JobNotFound, NoRunIdentity, SourceUnavailable  # noqa: F401


@dataclasses.dataclass(frozen=True)
class RunIdentity:
    """One attempt of one scheduled run of a job, in terms any scheduler can fill in.

    The ledger turns the external ids into internal keys: a job is (scheduler,
    workflow_id, task_id), a run adds (run_key, map_index), an attempt adds (attempt,
    generation). `job` is only a label.

    Attributes:
        job: job name, a label. Also the task id of a job run by hand.
        run_key: the scheduler's id of the run (Airflow: the DAG run id). Empty when the
            scheduler gave none: such an attempt is not judged and reads no overrides.
        attempt: try number within that run, starting at 1.
        job_type: which jobtypes.JobType handles the job.
        job_kind: 'batch' or 'streaming'. Only batch is handled today.
        scheduler: the scheduler deployment, e.g. 'airflow:prod-a'; 'manual' by hand.
        workflow_id: the workflow the task belongs to (Airflow: dag_id).
        task_id: the task within it; defaults to `job`.
        map_index: index of a mapped task instance, -1 when not mapped.
        generation: counts restarts of the run, if the scheduler restarts try numbers.
        interval_start, interval_end: the data interval of the run, if it has one.
        upstream: task ids this task waits for (the graph's `depends_on`).
        inlets, outlets: URIs of the Assets the task consumes and produces (the graph's
            `reads` and `writes`).
    """

    job: str
    run_key: str | None
    attempt: int
    job_type: str = "spark"
    job_kind: str = "batch"
    scheduler: str = "manual"
    workflow_id: str = ""
    task_id: str = ""
    map_index: int = -1
    generation: int = 0
    interval_start: str | None = None
    interval_end: str | None = None
    upstream: tuple[str, ...] = ()
    inlets: tuple[str, ...] = ()
    outlets: tuple[str, ...] = ()
    # What the task's DAG says about re-running it (tag `remediator:rerun-safe`); None
    # when the caller did not look, and the ledger keeps what it last read.
    tagged_safe: bool | None = None

    @property
    def identified(self) -> bool:
        """True if the scheduler named the run. 'unknown' is not a name."""
        return bool(self.run_key) and self.run_key != "unknown"


# How the reason of a safety hold starts: an output that could not be verified, or a run
# whose one memory retry is used. Such a hold stands even when no rule knows the failure.
HOLD_REASONS = ("output verification held:", "atomic batch unavailable", "output unverified:",
                "the run already had its one memory retry",
                "the one memory retry of this run")


@dataclasses.dataclass(frozen=True)
class Decision:
    """The outcome of judging one failed attempt.

    Attributes:
        retry: True to run another attempt; False exactly when action is 'escalate'.
        reason: why it stops, or a note on how it retries.
        error_code: the classification, if the failure was found.
        failure_id: the stored failure row.
        applied: the one setting this judgment changed, as {target_path: value}.
        action: 'adjust' (re-run with `applied`), 'retry' (re-run as-is),
            'retry_after' (re-run as-is once delay_s has passed) or 'escalate' (do not
            re-run; a human has to look).
        delay_s: seconds the scheduler should wait before the next attempt, for
            'retry_after'. A scheduler that cannot delay one retry uses its own delay.
        decision_id: the stored decision. Judging the same failure again returns the
            same decision and changes nothing.
        incident_id: the suspected group this failure was put in, if any.
        alert: False when the failure belongs to a group that was already reported, so
            a per-failure alert would repeat it.
        advice: a language model's cause and next step for an escalated or unknown
            failure (advice.py), already added to `reason`; a suggestion, never acted on.
        airflow_decides: True when the remediator makes no run of its own and has no
            positive reason to stop one: the scheduler's own retry settings apply.
            Never True with REMEDIATOR_STRICT=on.
        wait_s: for a task marked safe to re-run, the delay of the retry_after rule for
            this failure, whether or not the remediator makes the retry itself: the
            scheduler waits the longer of this and the task's own delay. None otherwise.
    """

    retry: bool
    reason: str
    error_code: str | None = None
    failure_id: int | None = None
    applied: dict | None = None
    action: str = rules.ESCALATE
    delay_s: int | None = None
    decision_id: int | None = None
    incident_id: int | None = None
    alert: bool = True
    advice: str | None = None
    airflow_decides: bool = False
    wait_s: int | None = None

    def __post_init__(self):
        if self.retry and self.action == rules.ESCALATE:       # built without an action
            object.__setattr__(self, "action", rules.ADJUST if self.applied else rules.RETRY)

    @property
    def held(self) -> bool:
        """True when a safety check, not a rule, says no further run may be made."""
        return not self.retry and self.reason.startswith(HOLD_REASONS)


def _suggest(conn, jt, cls: dict, cfg: dict, overrides: list[dict] | None = None
             ) -> tuple[dict, dict | None, bool | None]:
    """Ask the rule table what to do about the failure.

    Args:
        overrides: ledger.read_overrides(): what the rules know of settings already
            changed: their original values, and which of them this run's own earlier
            attempts changed (`own`; a value kept from an earlier run does not count).

    Returns:
        (the suggestion, the rule row it came from or None, error_types.retryable).
    """
    retryable, rows = rules.load(conn, cls["error_code"])
    overrides = overrides or []
    sug = rules.choose(cls["error_code"], retryable, rows, cfg, cls["failure_mode"],
                       jt.current_value, getattr(jt, "default_value", None),
                       _originals(overrides), {o["target_path"] for o in overrides if o.get("own")})
    rule = next((r for r in rows if r.get("rule_id") == sug.get("rule_id")), None) \
        if sug.get("rule_id") is not None else None
    return sug, rule, retryable


def _originals(rows: list[dict]) -> dict:
    """Map each overridden setting to the value the job had before it was changed."""
    return {o["target_path"]: o["original_value"] for o in rows if o.get("original_value")}


def _unit(ev: dict | None = None, name: str | None = None) -> dict:
    """Describe a submitted unit for the attempt row: its identity if known, its name."""
    if ev is None:
        return {"name": name}
    cluster, namespace, uid = ledger.unit_of(ev)
    return {"cluster": cluster, "namespace": namespace, "uid": uid, "name": ev["app_name"]}


def _now() -> datetime.datetime:
    return datetime.datetime.now(datetime.timezone.utc)


def with_advice(reason: str, text: str | None) -> str:
    """Return the reason a scheduler is given: the decision's, and the advice if any."""
    return f"{reason}. Advice (a suggestion, not acted on): {text}" if text else reason


def _from_row(row: dict, failure_id: int) -> Decision:
    """Rebuild the Decision a stored decision row stands for."""
    action = row["action"]
    applied = ({row["target_path"]: row["to_value"]}
               if action == rules.ADJUST and row.get("target_path") else None)
    text = (row.get("advice") or {}).get("text")
    return Decision(action != rules.ESCALATE, with_advice(row["reason"], text),
                    row.get("error_code"), failure_id,
                    applied, action, row.get("delay_s") if action == rules.RETRY_AFTER else None,
                    row["decision_id"], row.get("incident_id"),
                    alert=not row.get("incident_id"), advice=text,
                    airflow_decides=bool(row.get("airflow_decides")) and not config.STRICT,
                    wait_s=row.get("wait_s"))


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


# Failures that running the same program on the same input ends the same way again.
# A retry is pointless, so these stop the scheduler's retries too.
DETERMINISTIC = frozenset((
    "auth_rejected", "data_format", "dependency_missing", "http_client_error",
    "maintenance_guard", "non_resource", "permission_denied", "validation_failed"))
DETERMINISTIC_MODES = frozenset((("hang_no_executors", "standalone_too_large"),
                                 ("hang_no_executors", "executor_image")))
# The other side may have committed although the attempt failed.
AMBIGUOUS_WRITE = frozenset(("commit_state_unknown", "connection_lost", "hang_stuck_commit"))
# Evidence codes (the job type's written()) that show a write had started.
WRITE_STARTED = frozenset((
    "write_completed", "commit_logged", "command_ran", "write_stage_started",
    "side_effect_stage", "output_recorded", "commit_started", "committed",
    "still_running"))


def marked_safe_to_rerun(safety: str, outputs: list[dict] | None) -> bool:
    """True when the owner says running the job again is harmless: every output says
    `rerun_safe: yes` (the DAG tag, or the file) and the file does not say that the job's
    external writes are unsafe."""
    return safety == "yes" and not any(o.get("external_writes") == "unsafe"
                                       for o in outputs or [])


def risk_evidence(cls: dict, written: dict, safety: str, seen: str | None,
                  marked: bool = False) -> bool:
    """True when this failure gives a positive reason to stop the scheduler's own retries:
    the retry is pointless (a deterministic failure) or the evidence says it may write
    twice. Not knowing is not a reason. A job marked safe to re-run cannot be harmed by
    writing twice, so only a pointless retry stops it.

    Args:
        cls: the classification.
        written: the job type's reading of what the attempt wrote (_written).
        safety: the job's re-run safety: 'yes', 'no' or 'unknown'.
        seen: the evidence code the rerun gate stored, if it was asked.
        marked: marked_safe_to_rerun().
    """
    code = cls.get("error_code")
    if code in DETERMINISTIC or (code, cls.get("failure_mode")) in DETERMINISTIC_MODES:
        return True
    if marked or written["verdict"] == "none":
        return False
    if code in AMBIGUOUS_WRITE:
        return True
    if safety == "yes":                  # but the file says an external write is unsafe
        safety = "no"
    if written["verdict"] == "some" or written["code"] in WRITE_STARTED or seen == "committed":
        return True
    # Declared unsafe to write twice, and it is not known that nothing was written. A
    # failure no rule knows keeps the scheduler's retries, as it always has.
    return safety == "no" and code != shadow.UNKNOWN


# ---------------------------------------------------------------- safety net

def reconcile(conn, run: RunIdentity, ids, log=print) -> int:
    """Collect any failed unit from an earlier attempt of this run that was never judged.

    When the worker dies the scheduler does not ask for a judgment at that moment. The
    unit that attempt submitted survives with nobody having classified it. It is stored
    and classified here; it gets no candidates, no score and no decision.

    Returns:
        How many failures were picked up.
    """
    jt = jobtypes.get(run.job_type)
    picked = 0
    overrides = ledger.read_overrides(conn, ids)
    for t in range(1, run.attempt):
        earlier = dataclasses.replace(run, attempt=t)
        if ledger.attempt_has_failure(conn, ids, earlier):
            continue
        app = jt.find(earlier)
        if not app:
            continue
        try:
            ev = jt.collect(app)
            if ev["state"] != "FAILED":
                continue
            cls = jt.classify(ev)
            sug, _, _ = _suggest(conn, jt, cls, ev["config"], overrides)
            ledger.store_failure(conn, ev, cls, sug, earlier, ids, jt.store_details,
                                 signals=jt.signals(ev, cls),
                                 classifier_ver=jt.classifier_version)
            log(f"safety net: picked up attempt {t}'s unjudged failure - {app} -> {cls['error_code']}")
            picked += 1
        except JobNotFound as exc:
            log(f"safety net: could not collect {app} - {exc}")
    return picked


# ---------------------------------------------------------------- kept settings

def _may_fail_once(conn, ids, log) -> bool:
    """Say whether a run of this job may be made to fail once on purpose.

    A step back can fail the attempt that tries it, and the run then needs a re-run. A
    job whose outputs do not allow one (rerun_gate) is never given a lower value: its
    kept settings stay as they are.
    """
    safety = (_rerun_safety(conn, ids.job_id, ledger.now(conn), log) or {}).get(
        "rerun_safe", shadow.UNKNOWN)
    return safety == "yes" or (safety != "no" and config.rerun_unknown_allowed())


def _stepdown(conn, ids, run: RunIdentity, rows: list[dict], log) -> dict | None:
    """Return the step back this attempt is submitted with, starting one if it is due.

    A kept override is re-tested with one step back toward the job's original value
    (rules.step_back) when

        it has expired (REMEDIATOR_OVERRIDE_TTL_DAYS after it was last shown to be
        needed), or
        REMEDIATOR_STEPDOWN_AFTER_RUNS runs in a row completed with it and no step back
        from this value has failed since it was kept.

    Only the first attempt of a run tries one, and only one setting per run, so a
    failure can be put down to it. What follows is decided where the attempt ends:
    record_attempt() keeps the lower value after a success, judge() goes back to the
    kept value after any failure. An attempt that was never judged leaves the step-down
    open; the next attempt of the run closes it here as 'unobserved' and runs with the
    kept value.

    Not tried when the original value is not known (an override older than migration
    10), when the rule that set the value is gone, or for a job that may not be re-run
    (_may_fail_once).
    """
    sd = ledger.stepdown_of(conn, ids)
    if sd:
        if sd["outcome"] != "pending":
            return None
        if sd["try_number"] == run.attempt:
            return sd                              # asked again for the same attempt
        ledger.end_stepdown(conn, sd["stepdown_id"], "unobserved")
        log(f"step-down of {sd['target_path']} to {sd['to_value']} was never judged: "
            f"back to {sd['from_value']}, kept")
        return None
    if run.attempt != 1 or any(o["own"] for o in rows):
        return None
    due = [(o, "expired" if o["expired"] else "successes") for o in rows
           if o.get("rule") and o.get("original_value")
           and (o["expired"] or (0 < config.STEPDOWN_AFTER_RUNS <= o["successes"]
                                 and not o["held"]))]
    if not due or not _may_fail_once(conn, ids, log):
        return None
    for o, cause in sorted(due, key=lambda x: (x[1] != "expired", x[0]["target_path"])):
        lower = rules.step_back(o["rule"], o["value"], o["original_value"])
        if lower is None:
            continue
        sd = ledger.begin_stepdown(conn, ids, run, o, lower, cause)
        log(f"step-down: trying {o['target_path']}={lower} instead of the kept {o['value']} "
            f"(original {o['original_value']}; "
            + ("it expired" if cause == "expired"
               else f"{o['successes']} runs completed with it") + ")")
        return sd
    return None


def _back_up(sd: dict, cls: dict) -> tuple[dict, str]:
    """Build the answer to a failed step-down: re-run with the kept value.

    Whatever the attempt failed with, it did not run with the settings that were known
    to work, so the rule for that error is not asked. Returns the suggestion and the
    step-down's outcome ('failed_same' when the error type is the one the override came
    from).
    """
    outcome = "failed_same" if cls["error_code"] == sd["error_code"] else "failed_other"
    return ({"action": rules.ADJUST, "rule_id": sd["rule_id"],
             "suggest_path": sd["target_path"], "suggest_from": sd["to_value"],
             "suggest_to": sd["from_value"], "direction": "up",
             "original": sd["original_value"]}, outcome)


# ---------------------------------------------------------------- the three calls

def overrides_for(run: RunIdentity, log=print, *, verifying=False, declarations=None) -> dict[str, str]:
    """Return the settings this attempt should be submitted with, as {target_path: value}.

    They are the job's verified overrides (an earlier run succeeded with them) plus
    the ones this run's earlier attempts were judged to need. Before reading them,
    earlier attempts of this run that were never judged are picked up. One verified
    override may be replaced by a lower value for this attempt, to find out whether it
    is still needed (_stepdown).

    This is the last call before the submit, so it also records the attempt: the full
    set of settings it is submitted with and the decision it executes.

    A run the scheduler did not name gets no overrides and no record.
    """
    if not run.identified:
        log("no run id from the scheduler: submitting without overrides, nothing recorded")
        return {}
    conn = ledger.connect()
    try:
        ids = ledger.ensure_run(conn, run)
        if run.attempt > 1:
            previous = dataclasses.replace(run, attempt=run.attempt - 1)
            prior = None if verifying else ledger.verification_for(conn, ids, previous)
            if prior and not (declarations is not None and prior.get("presence_only")):
                raise verification.ContractRequired("verified retry requires the original contract")
            reconcile(conn, run, ids, log)
        rows = ledger.read_overrides(conn, ids)
        settings = {o["target_path"]: o["value"] for o in rows}
        try:
            sd = _stepdown(conn, ids, run, rows, log)
        except Exception as exc:           # noqa: BLE001 - the kept values still apply
            log(f"step-down skipped - {type(exc).__name__}: {exc}")
            try:
                conn.rollback()
            except Exception:              # noqa: BLE001
                pass
            sd = None
        if sd:
            if sd["to_value"] == sd["original_value"]:
                del settings[sd["target_path"]]        # the job's own value
            else:
                settings[sd["target_path"]] = sd["to_value"]
        if declarations is not None:
            declarations.extend(ledger.job_outputs(conn, ids.job_id, ledger.now(conn)))
            if run.attempt > 1 and prior and prior["outputs"] != declarations:
                raise verification.ContractRequired("output declaration changed")
        decision_id = ledger.begin_attempt(conn, ids, run, settings)
    finally:
        conn.close()
    for o in rows:
        if o["target_path"] not in settings or settings[o["target_path"]] != o["value"]:
            continue
        log(f"applying override {o['target_path']}={o['value']} "
            f"(failure_id={o['from_failure_id']}"
            f"{'' if o['own'] else ', verified by an earlier run'})")
    if decision_id:
        log(f"this attempt executes decision_id={decision_id}")
    return settings


def record_attempt(run: RunIdentity, settings: dict[str, str], succeeded: bool,
                   log=print) -> None:
    """Record how an attempt ended and, if it succeeded, verify its overrides.

    A success also makes the outcome of the decision this attempt executed 'succeeded'.
    A failed attempt's outcome is filled in when its failure is stored, by judge().

    The kept overrides the attempt ran with count it (ledger.tally_run). If it was
    trying one of them a step lower and completed, the lower value is kept from now on,
    or the override is deleted when that value is the job's original one.

    Args:
        run: the attempt.
        settings: what overrides_for() returned for it.
        succeeded: True if the attempt completed successfully.
    """
    if not run.identified:
        return
    jt = jobtypes.get(run.job_type)
    name = jt.find(run) or jt.unit_name(run)
    conn = ledger.connect()
    try:
        ids = ledger.ensure_run(conn, run)
        if not succeeded:
            ledger.finish_attempt(conn, ids, run, _unit(name=name), "FAILED",
                                  settings=settings or {})
            ledger.tally_run(conn, ids, settings or {}, False)
            return
        # These settings worked. They now apply to later runs too, until a human folds
        # them into the job. Verified, and the outcome recorded, before collecting, so a
        # collection error cannot lose either.
        proof = ledger.verification_for(conn, ids, run)
        if proof and proof.get("result") != "complete":
            raise verification.ContractRequired("cannot record an unverified success")
        verified = ledger.mark_overrides_succeeded(conn, ids)
        if verified:
            log(f"succeeded with {verified} new override(s); kept for later runs")
        sd = ledger.stepdown_of(conn, ids)
        if (sd and sd["outcome"] == "pending" and sd["try_number"] == run.attempt
                and ledger.end_stepdown(conn, sd["stepdown_id"], "succeeded")):
            gone = sd["to_value"] == sd["original_value"]
            log(f"step-down succeeded: {sd['target_path']} "
                + (f"is back at the job's own {sd['to_value']}; the override is removed"
                   if gone else f"{sd['from_value']} → {sd['to_value']}, kept"))
        else:
            ledger.tally_run(conn, ids, settings or {}, True)
        ledger.finish_attempt(conn, ids, run, _unit(name=name), "COMPLETED",
                              settings=settings or {})
        try:
            ev = jt.collect(name)
        except JobNotFound:
            # A task log is still being written by the task that is recording itself
            return
        ledger.finish_attempt(conn, ids, run, _unit(ev), "COMPLETED", *jt.usage(ev))
    finally:
        conn.close()


def _check_candidates(cands: list[dict], run, cls, sug, stop, cfg, prev, blocked, asis,
                      rerun: dict | None) -> None:
    """Run the code checks on every candidate; set `eligible` and `ineligible_reason`.

    The rule's answer (position 1) is eligible exactly when no stop condition holds: it
    is what will run. Any other candidate is a re-run the rule did not choose, so on
    top of the same caps it needs the job's outputs declared re-run safe.
    """
    for c in cands:
        if c["position"] == 1:
            why = stop
        else:
            alt = {"action": c["kind"], "delay_s": c.get("delay_s"),
                   "max_retries": sug.get("max_retries")}
            why = stop_reason(run.attempt, cls, alt, cfg, prev, blocked, asis_retries=asis)
            safe = (rerun or {}).get("rerun_safe", shadow.UNKNOWN)
            if not why and safe != "yes":
                why = (f"re-run safety is '{safe}': a re-run the rule did not choose needs "
                       f"every output declared safe")
        c["eligible"], c["ineligible_reason"] = why is None, why


def rerun_gate(safety: str, action: str, cls: dict, no_write: str | None,
               unknown: str | None = None, no_write_errors: tuple | None = None,
               seen: str | None = None) -> tuple[str | None, str | None, str | None]:
    """Decide whether the rule's re-run may go ahead given the job's declared outputs.

    Every action but 'escalate' runs the whole job again. After a partial write that is
    only safe if the job's outputs say so (config/job_outputs.yaml):

        yes      re-run
        no       do not re-run, unless this attempt cannot have written anything
        unknown  (an undeclared job included, and a declaration that could not be read)
                 REMEDIATOR_RERUN_UNKNOWN: anything but 'allow', the default 'escalate'
                 included, is treated like 'no'; 'allow' re-runs

    "Cannot have written anything" is the job type's reading of the attempt (the driver
    pod never started, the task body never ran, the job failed before its write stage),
    or an error type the owner listed in REMEDIATOR_NO_WRITE_ERRORS. judge() also asks
    the outputs themselves (commit_check.py) before it lets a refusal stand.

    Args:
        safety: ledger.rerun_safety()['rerun_safe'].
        action: the rule's action: adjust, retry or retry_after.
        cls: the classification.
        no_write: the job type's reason why nothing was written, or None.
        unknown, no_write_errors: the two settings; read from config when None.
        seen: why a write cannot be ruled out, for the reason of a refusal.

    Returns:
        (why the re-run is refused, or None; a short code for that: 'declared_unsafe' or
        'not_declared_safe'; a note for a re-run that goes ahead although the outputs
        are not safe, or None).
    """
    unknown = config.RERUN_UNKNOWN if unknown is None else unknown
    listed = config.NO_WRITE_ERRORS if no_write_errors is None else no_write_errors
    if safety == "yes" or (safety != "no" and unknown == "allow"):
        return None, None, None
    code = cls["error_code"]
    if not no_write and code in listed:
        no_write = f"{code} is listed in REMEDIATOR_NO_WRITE_ERRORS"
    if no_write:
        return None, None, f"re-run safety is '{safety}', but {no_write}: nothing was written"
    tail = f"{': ' + seen if seen else ''} (the rule's action was {action})"
    if safety == "no":
        return (f"re-run refused: an output of this job is declared rerun_safe=no and "
                f"{code} may have left a partial write{tail}", "declared_unsafe", None)
    return (f"re-run refused: this job's outputs are not declared re-run safe "
            f"(rerun_safe={safety}, REMEDIATOR_RERUN_UNKNOWN={unknown}) and {code} may "
            f"have left a partial write{tail}", "not_declared_safe", None)


def _written(jt, ev: dict, cls: dict) -> dict:
    """Ask the job type whether the attempt had reached its write: {verdict: 'none',
    'some' or 'maybe'; code; why}. A job type that cannot say gives 'maybe'."""
    ask = getattr(jt, "written", None)
    if ask:
        return ask(ev, cls)
    ask = getattr(jt, "nothing_written", None)
    why = ask(ev, cls) if ask else None
    if why:
        return {"verdict": "none", "code": "not_started", "why": why}
    return {"verdict": "maybe", "code": "no_evidence", "why": None}


def _outputs(conn, job_id: int, as_of, log) -> list[dict] | None:
    """Read the job's declared outputs, or None if they cannot be read."""
    try:
        return ledger.job_outputs(conn, job_id, as_of)
    except Exception as exc:               # noqa: BLE001
        log(f"could not read the job's outputs - {type(exc).__name__}: {exc}")
        try:
            conn.rollback()
        except Exception:                  # noqa: BLE001
            pass
        return None


def _committed(jt, ev: dict, run: RunIdentity, outputs: list[dict] | None,
               log) -> tuple[str, str]:
    """Ask the job's declared outputs whether this attempt committed (commit_check.py).
    Outputs that could not be read, or a check that breaks, give no answer."""
    if outputs is None:
        return commit_check.UNKNOWN, ""
    try:
        facts = {"unit": ev.get("app_name"), "job": run.job, "run_key": run.run_key,
                 "attempt": run.attempt, "started_at": ev.get("started_at"),
                 "failed_at": ev.get("failed_at"),
                 **(jt.commit_facts(ev) if hasattr(jt, "commit_facts") else {})}
        return commit_check.ask_all(outputs, facts)
    except Exception as exc:               # noqa: BLE001
        log(f"commit check skipped - {type(exc).__name__}: {exc}")
        return commit_check.UNKNOWN, ""


def plan_covers(outputs):
    return bool(outputs) and all(o.get("external_writes") == "none" and
                                 o.get("write_evidence") != "off" for o in outputs)


def _rerun_check(jt, ev: dict, cls: dict, run: RunIdentity, safety: str,
                 action: str, log, outputs) -> tuple[str | None, str | None, str | None, str | None]:
    """A negative snapshot cannot exclude a late commit."""
    w = _written(jt, ev, cls)
    if w["verdict"] == "some" and safety != "no":
        return ("re-run refused: a completed write was observed", "not_declared_safe",
                None, w["code"])
    if safety == "yes" and outputs and any(
            o.get("external_writes") not in ("none", "idempotent") for o in outputs):
        safety = "no"
        if w["code"] != "not_started":
            return ("re-run refused: external writes are unsafe or unreviewed",
                    "declared_unsafe", None, "evidence_off")
    if safety != "yes" and w["code"] != "not_started":
        if w["verdict"] == "none" and not plan_covers(outputs):
            w = {"verdict": "maybe", "code": "evidence_off",
                 "why": ("the job's outputs could not be read" if outputs is None else
                         "an output of this job declares write_evidence off or external "
                         "writes are unresolved")}
    no_write = w["why"] if w["verdict"] == "none" else None
    stop, refused, note = rerun_gate(safety, action, cls, no_write,
                                     seen=None if no_write else w["why"])
    if not stop:
        checks = [o for o in outputs or [] if o.get("commit_check") is not None]
        if checks:
            answer, said = _committed(jt, ev, run, checks, log)
            if answer != commit_check.NOT_COMMITTED:
                return ("re-run refused: " + (said or "commit check unavailable"),
                        "declared_unsafe" if safety == "no" else "not_declared_safe",
                        None, "committed" if answer == commit_check.COMMITTED else "no_evidence")
        return None, None, note, (w["code"] if no_write else "listed_error") if note else None
    evidence = w["code"]
    if w["verdict"] == "maybe" and w["code"] != "still_running":
        answer, said = _committed(jt, ev, run, outputs, log)
        if answer == commit_check.NOT_COMMITTED:
            said += " at lookup time, but a late commit remains possible"
        if answer == commit_check.COMMITTED:
            evidence = "committed"
        if said and "no output" not in said:
            stop = f"{stop}; {said}"
    return stop, refused, None, evidence


def _rerun_safety(conn, job_id: int, as_of, log) -> dict | None:
    """Read the job's declared re-run safety. None when it cannot be read: the gate then
    treats it as 'unknown'."""
    try:
        return ledger.rerun_safety(conn, job_id, as_of)
    except Exception as exc:               # noqa: BLE001
        log(f"could not read re-run safety, taken as unknown - {type(exc).__name__}: {exc}")
        try:
            conn.rollback()
        except Exception:                  # noqa: BLE001
            pass
        return None


def _recurring(conn, failure_id: int, cls: dict, resource: dict | None, as_of) -> str | None:
    """Return the reason to stop re-running as-is a failure that recurs across runs, or
    None.

    The cap on as-is re-runs is counted inside one run. A job whose every scheduled run
    fails once the same way never reaches it: each run is told to wait and try again,
    for ever. So earlier runs of the same job that failed with the same error type (on
    the same resource, where the failure names one) are counted too. A count that cannot
    be read stops nothing.
    """
    try:
        n = ledger.recurrences(conn, failure_id, as_of, config.RECURRENCE_WINDOW_S)
    except Exception:                      # noqa: BLE001
        try:
            conn.rollback()
        except Exception:                  # noqa: BLE001
            pass
        return None
    if n < config.MAX_RECURRENCES:
        return None
    on = f" on {resource['key']}" if (resource or {}).get("key") else ""
    return (f"{cls['error_code']}: recurring across runs: {n} earlier run(s) of this job "
            f"failed the same way{on} in the last {config.RECURRENCE_WINDOW_S}s "
            f"(cap {config.MAX_RECURRENCES}): not transient")


def _group(conn, failure_id: int, cls: dict, as_of, log, resource: dict | None = None,
           recurring: bool = False) -> dict | None:
    """Put a failure in the suspected incident it belongs to, if any: a commit_conflict
    in the one of its write target, a failure that points at a resource (a file, an
    address) in the one of that resource, and a failure that recurs across runs without
    naming a resource in the one of its own job.

    A recurring failure is the first of its incident to be escalated only once: that one
    alerts (`alert` True), the runs after it are escalated without a new alert.

    The group only saves alerts: N writers losing commits on one table, or one
    unreadable file failing a task every hour, are one thing to look at. It changes no
    decision. Grouping must not stop a judgment, so its own errors are logged and the
    failure goes on ungrouped.
    """
    by_resource = cls["error_code"] != "commit_conflict"
    keyed = bool((resource or {}).get("key"))
    if by_resource and not keyed and not recurring:
        return None
    try:
        if not by_resource:
            g = ledger.group_commit_conflict(conn, failure_id, as_of, config.INCIDENT_WINDOW_S)
        elif keyed:
            g = ledger.group_by_resource(conn, failure_id, as_of, config.RESOURCE_WINDOW_S)
        else:
            g = ledger.group_by_resource(conn, failure_id, as_of, config.RECURRENCE_WINDOW_S,
                                         by_job=True)
        if recurring and g["incident_id"]:
            g["alert"] = ledger.escalate_incident(conn, g["incident_id"], failure_id)
    except Exception as exc:               # noqa: BLE001
        log(f"could not group the failure - {type(exc).__name__}: {exc}")
        try:
            conn.rollback()
        except Exception:                  # noqa: BLE001
            pass
        return None
    if g["incident_id"]:
        what = (f"{cls['error_code']} on {resource['key']}" if by_resource and keyed
                else f"{cls['error_code']} recurring in one job" if by_resource
                else "commit_conflict on a shared write target")
        head = (f"incident {g['incident_id']} (suspected, confidence {g['confidence']}): "
                f"{what}, {g['members']} failures")
        g["head"] = head
        if not g["alert"]:
            log(f"{head}; already reported, no new alert")
        # the alert itself is sent by judge() once the decision is stored (_tell)
    return g


def _strongest_mode(policies: dict[str, dict]) -> str:
    """The highest mode any judge's policy is in, for the decision row's `mode`."""
    modes = [p.get("mode") for p in policies.values() if p and p.get("mode") in promotion.MODES]
    return max(modes, key=promotion.MODES.index) if modes else "shadow"


def _tell(conn, run: RunIdentity, cls: dict, row: dict, failure_id: int,
          action: str, reason: str, refused: str | None, group: dict | None,
          advised: str | None, log, own_alert: bool = True,
          governed: "governor.Verdict | None" = None) -> None:
    """Tell a person about a decision, once. Never raises and never changes the decision.

    A failure that is escalated (kind 'escalate', or 'held' when a re-run was refused for
    safety) and the first alert of an incident (kind 'incident') are told; one message per
    failure and one per incident, whichever channel (notify.py). A failure the job type says
    has no alert of its own (it only reports another task's failure) tells nobody unless it
    is in an incident.
    """
    try:
        if governed is not None and governed.key:
            # A budget or a trip is one message per window or per pause, not one per failure.
            notify.notify(governor.event(governed, run), conn, log)
            return
        incident = (group or {}).get("incident_id")
        if incident and (action == rules.ESCALATE or group.get("alert")):
            kind = "incident"
        elif action == rules.ESCALATE and own_alert:
            kind = "held" if refused else "escalate"
        else:
            return
        head = (group or {}).get("head")
        ev = notify.event_for(
            kind, run=run, cls=cls, failure_id=failure_id, decision_id=row["decision_id"],
            why=reason, action=action, incident_id=incident,
            members=(group or {}).get("members"), advice=advised,
            log_line=f"ALERT {head}" if kind == "incident" and head else None)
        notify.notify(ev, conn, log)
    except Exception as exc:               # noqa: BLE001
        log(f"notification skipped - {type(exc).__name__}")
        try:
            conn.rollback()
        except Exception:                  # noqa: BLE001
            pass


def _stored_decision(run: RunIdentity) -> Decision | None:
    """Return the decision already made for this attempt's failure, or None.

    For an attempt whose unit is gone: a job that was still running is stopped once it
    is judged (stop_unit), and judging it again must still return the same decision.
    A ledger that cannot be read answers None.
    """
    try:
        conn = ledger.connect()
        try:
            ids = ledger.ensure_run(conn, run)
            # previous_attempt reads the failure of attempt - 1
            after = dataclasses.replace(run, attempt=run.attempt + 1)
            mine = ledger.previous_attempt(conn, ids, after)
            row = ledger.get_decision(conn, mine["failure_id"]) if mine else None
            return _from_row(row, mine["failure_id"]) if row else None
        finally:
            conn.close()
    except Exception:                      # noqa: BLE001
        return None


def _size_note(features: dict | None) -> str:
    """A sentence for a person when the held batch is of a size nobody verified."""
    try:
        plan = model.load().size_plan(features) if features else None
    except Exception:                      # noqa: BLE001 - a note never changes a decision
        return ""
    if not plan:
        return ""
    where = ("falls between the verified sizes" if plan["where"] == "gap"
             else "is larger than any size that fit")
    return (f" (input of {plan['input_rows']} rows {where}; the setting was verified up "
            f"to {plan['verified_rows']} rows. Nothing is guessed. A separately approved "
            f"partitioned recovery needs {plan['chunks']} chunk(s) of at most "
            f"{plan['verified_rows']} rows, docs/partitioned.md; if memory grows with rows "
            f"about {plan['scaled_mib']} MiB would hold it, untested)")


def _memory_retry(jt, cls, sug, proof, stop, gate, scores, stored, versions, policies,
                  features, snapshot: dict) -> tuple[str | None, str | None, bool]:
    """Apply the one-bigger-retry policy (oom_retry.py) to a memory adjustment.

    Returns (why to hold or None, the value to retry with or None, True when a model
    veto that only came from an unverified batch size was lifted). A veto the model
    would also give without that size rule stands.
    """
    size_veto = bool(gate.stop) and stop == gate.stop and gate.judge == "model"
    plan = mdl = None
    if size_veto:
        try:
            mdl = model.load()
            plan = mdl.size_plan(features) if mdl and features else None
            if plan:
                plain = model.Model({**mdl.data, "baseline": {**mdl.data["baseline"],
                                                              "workload": {}}})
                said = {**scores, "model": {**scores.get("model", {}),
                                            stored[0]["candidate_id"]: plain.score(features)}}
                if promotion.gate({j: p for j, p in policies.items() if p}, said, stored,
                                  versions, cls["error_code"]).stop:
                    plan = None
        except Exception:                      # noqa: BLE001 - the veto then stands
            plan = None
        if not plan:
            return stop, None, False
    elif stop:
        return stop, None, False
    elif features:
        try:
            mdl = model.load()
            plan = mdl.size_plan(features) if mdl else None
        except Exception:                      # noqa: BLE001
            plan = None
    if not getattr(jt, "memory_oom", lambda c: False)(cls):
        return ("the cause is not a confirmed out-of-memory error: no memory retry",
                None, size_veto)
    if not proof:
        return ("no output verification: a retried result could not be checked, so no "
                "memory retry (docs/oom-retry.md: declare `verify:` and run Spark with "
                "`remediator spark-submit`)", None, size_veto)
    spec = (snapshot or {}).get("step_by") or {}
    tops = [model.mib(spec.get("ceiling"))] if spec.get("ceiling") else []
    origin = model.mib(sug.get("original") or sug.get("suggest_from"))
    if spec.get("max_factor") and origin:
        tops.append(origin * float(spec["max_factor"]))
    value, why = oom_retry.choose(
        sug["suggest_to"], limit=oom_retry.limit_mib(),
        needed_mib=plan["scaled_mib"] if plan else None,
        rule_top_mib=min(tops) if tops else None)
    return why, value, size_veto


def judge(run: RunIdentity, log=print, jev_client="env", record_only: bool = False,
          llm_client="env",
          signal: str | None = None, *, input_rows: int | None = None,
          retries_left: bool = False, may_wait: bool = False) -> Decision:
    """Judge one failed attempt: collect, classify, store, score in shadow, decide.

    The rule's action is followed unless a stop condition turns it into 'escalate'. One
    of them is re-run safety: a job whose outputs are declared unsafe to write twice is
    not re-run unless the attempt cannot have written anything (_rerun_check).
    Only 'adjust' writes an override. Judging the same failure twice returns the first
    decision and writes nothing.

    An attempt that was trying a kept override one step lower (_stepdown) is not asked
    what its rule would do: whatever it failed with, the answer is to go back to the
    kept value and re-run (_back_up). The step-down is closed with the decision.

    Order (docs/ontology.md, write path): collect and classify with no transaction;
    store the failure and get its id; return the existing decision if there is one;
    build and check the candidates; call Jev outside any transaction; then one short
    transaction for the decision, its outcome row and its override.

    Args:
        run: the failed attempt.
        log: where to write progress lines.
        jev_client: the Jev client for shadow scoring; 'env' builds one from JEV_API_KEY
            (none if it is not set), None turns scoring off.
        llm_client: the same for a local language model (llm_judge); 'env' builds one when
            REMEDIATOR_JUDGES has 'llm' and REMEDIATOR_LLM_MODEL names a model.
        record_only: store the decision with mode 'observe' and write no override, even
            for 'adjust'. See observe().
        input_rows: optional pre-retry count of a complete, immutable batch. Supply
            it only when record sizes are comparable across runs of this workload.
        retries_left: True when the scheduler has a retry of its own left. A decision it
            is left to (Decision.airflow_decides) then tells nobody: it is not over.
        may_wait: True when late recovery (recover.py) may keep this attempt alive: a
            decision it would wait out tells nobody yet.
        signal: why the scheduler ended the attempt, when the job did not fail by
            itself: 'timeout' if its deadline passed. The job type then collects from
            the job as it is, possibly still running, and classifies a hang instead of
            a crash. Nothing is stopped here: the evidence is stored first, and the
            adapter calls stop_unit() afterwards.

    Raises:
        NoRunIdentity: if the scheduler gave no run id. The attempt is not judged; a
            scheduler adapter falls back to its own retry behaviour.
        SourceUnavailable: if where the attempt's evidence is (the cluster) could not
            be asked. Nothing is stored and nothing is decided: "no answer" is neither
            "no such job" nor "no failed executors". The adapter falls back to the
            scheduler's own retry behaviour, as for any error here.
    """
    _workload.validate(input_rows)
    if not run.identified:
        raise NoRunIdentity(f"no run id for {run.job} attempt {run.attempt}: not judged")
    jt = jobtypes.get(run.job_type)
    app = jt.find(run, strict=True)
    if not app:
        earlier = _stored_decision(run)
        if earlier:
            log(f"the unit is gone; already decided (decision_id={earlier.decision_id}): "
                f"{earlier.action}")
            return earlier
        return Decision(False, f"no {jt.name} job found for {jt.unit_name(run)}",
                        airflow_decides=not config.STRICT)

    ev = jt.collect(app, signal=signal, strict=True)
    cls = jt.classify(ev)
    signals = jt.signals(ev, cls)
    conn = ledger.connect()
    try:
        ids = ledger.ensure_run(conn, run)
        if run.tagged_safe is not None:
            ledger.set_tagged_safe(conn, ids.job_id, run.tagged_safe)
        sug, rule, retryable = _suggest(conn, jt, cls, ev["config"],
                                        ledger.read_overrides(conn, ids))
        sd = ledger.stepdown_of(conn, ids)
        stepdown = None
        if sd and sd["outcome"] == "pending" and sd["try_number"] == run.attempt:
            sug, outcome = _back_up(sd, cls)
            rule, retryable = {"rule_id": sd["rule_id"]}, True
            stepdown = (sd["stepdown_id"], outcome)
        proof = ledger.verification_for(conn, ids, run)
        certified = False
        hold = None
        if proof:
            outputs = verification.for_run(
                _outputs(conn, ids.job_id, ledger.now(conn), log), proof)
            w = _written(jt, ev, cls)
            ambiguous = cls["error_code"] in ("connection_lost", "commit_state_unknown")
            if (not verification.matches(outputs, proof) or proof["result"] != "pristine"
                    or (not proof.get("rc") and not atomic_batch.is_atomic(proof))
                    or ev.get("live") or ev.get("state") != "FAILED"
                    or signal or w["verdict"] == "some" or w["code"] == "still_running"
                    or (ev.get("writes") or {}).get("state") == "finished"
                    or len((ev.get("task") or {}).get("submits") or []) != 1):
                hold = "output verification held: " + proof["result"]
            elif atomic_batch.is_atomic(proof):
                if (not stepdown and not (ev.get("history") or {}).get("sql_writes")
                        and atomic_batch.history_matches(proof, ev.get("writes") or {})
                        and atomic_batch.retryable(proof)):
                    certified = True
                    sug = {"action": rules.RETRY}
                    rule, retryable = {"action": rules.RETRY, "source": "atomic batch"}, True
                else:
                    hold = "atomic batch unavailable, committed or conflicting"
            elif proof.get("authority") and verification.absence(proof, outputs):
                certified = True
                if ambiguous and not stepdown:
                    sug = {"action": rules.RETRY}
                    rule, retryable = {"action": rules.RETRY, "source": "final rejection"}, True
            elif (ambiguous or proof.get("prewrite") != w["code"] or w["verdict"] != "none"
                  or w["code"] not in ("no_write_query", "write_stage_not_started")):
                hold = "output unverified: check request fence or complete pre-write history"
        if sug.get("action") == rules.RETRY_AFTER and sug.get("jitter_s"):
            # This failure's own wait, fixed by its identity. Set before anything is
            # stored, so the failure, the candidate and the decision all carry it and
            # judging the failure again finds the same number.
            sug["delay_s"] = rules.jittered_delay(
                sug["delay_s"], sug["jitter_s"], str((ev.get("unit") or {}).get("uid") or app))
        fid = ledger.store_failure(conn, ev, cls, sug, run, ids, jt.store_details,
                                   signals=signals, classifier_ver=jt.classifier_version)
        log(f"judged {app} -> {cls['error_code']}"
            f"{'/' + cls['failure_mode'] if cls.get('failure_mode') else ''}"
            f" (failure_id={fid})")
        if not proof and any(o.get("verify") for o in
                             _outputs(conn, ids.job_id, ledger.now(conn), log) or []):
            log("this task declares `verify:` but this attempt was not verified: run Spark "
                "with `remediator spark-submit -- …` where `spark-submit` was "
                "(docs/verification.md#quick-start)")
        earlier = ledger.get_decision(conn, fid)
        if earlier:
            log(f"already decided (decision_id={earlier['decision_id']}): {earlier['action']}")
            return _from_row(earlier, fid)

        as_of = ledger.now(conn)
        prev = ledger.previous_attempt(conn, ids, run)
        asis = ledger.asis_retries(conn, ids, run)
        used = ledger.oom_retry_of(conn, ids)
        if used and run.attempt > used["try_number"]:
            hold = hold or (f"the run already had its one memory retry ({used['target_path']}="
                            f"{used['to_value']}) and it did not finish verified: a person "
                            f"takes it")
        stop = hold or stop_reason(run.attempt, cls, sug, ev["config"], prev, jt.blocked,
                           asis_retries=asis)
        # The graph: this failure's lineage, then the questions of docs/ontology.md,
        # section 1, as of now. It can add caution and context; it adds no action.
        gctx = (graph_context.judgment_context(conn, run=run, ids=ids, ev=ev, failure_id=fid,
                                               cls=cls, as_of=as_of, env=config.ENV, log=log)
                if config.graph_on() else None)
        # Re-run safety: asked only when a re-run is what would happen next.
        rerun = _rerun_safety(conn, ids.job_id, as_of, log)
        safety = (rerun or {}).get("rerun_safe", shadow.UNKNOWN)
        snapshot = verification.for_run(_outputs(conn, ids.job_id, as_of, log), proof)
        refused = note = write_seen = None
        if proof and snapshot != outputs:
            stop = "output declaration changed during verification"
        if certified and not stop and atomic_batch.is_atomic(proof):
            note, write_seen = "atomic business key and input checked", "atomic_batch"
        elif certified and not stop:
            note, write_seen = "terminal rejection and exclusive fence confirmed", "final_absence"
        elif not stop:
            stop, refused, note, write_seen = _rerun_check(
                jt, ev, cls, run, safety, sug["action"], log, snapshot)
        if not stop and sug.get("action") != rules.ESCALATE:
            stop = graph_context.caution(gctx, cls)        # an upstream run failed (Q2)
            if not stop and sug.get("action") != rules.RETRY:     # a retry is held below
                wait = graph_context.wait_note(gctx, cls)
                note = f"{note}; {wait}" if note and wait else note or wait
        if not stop and sug.get("action") == rules.RETRY:
            # The cause is shared and not gone: the same re-run, later (bounded, spread).
            held = graph_context.wait_instead(
                gctx, cls, str((ev.get("unit") or {}).get("uid") or app))
            if held:
                sug = {**sug, "action": rules.RETRY_AFTER, "delay_s": held[0]}
                note = f"{note}; {held[1]}" if note else held[1]
        recurring = False
        if not stop and sug.get("action") in rules.AS_IS:
            stop = _recurring(conn, fid, cls, ev.get("resource"), as_of)
            recurring = stop is not None
        # The kill switch and the global budgets: the last word on any automatic re-run,
        # asked only when the decision would re-run and is not just being recorded.
        governed = None
        if not stop and not record_only and sug.get("action") != rules.ESCALATE:
            governed = governor.check(conn, run, cls, sug, log, ledger)
            stop = governed.reason if governed else stop
        group = _group(conn, fid, cls, as_of, log, ev.get("resource"), recurring)
        if not (group and group.get("incident_id")) and (gctx or {}).get("infra_group"):
            group = gctx["infra_group"]                 # an outage: one incident, one alert
            log(f"incident {group['incident_id']} (suspected, confidence {group['confidence']}): "
                f"{cls['error_code']} on {group['resource_key']}, {group['members']} failures; "
                f"already reported, no new alert")

        # Shadow: candidates, code checks, Jev. Only the promotion gate below reads the scores.
        policy = chosen = suggestion = None
        stored: list[dict] = []
        scores: dict[str, dict] = {}
        size_features: dict[int, dict] = {}
        policies: dict[str, dict] = {}
        versions: dict[str, tuple[str, str]] = {}
        try:
            policy = ledger.active_policy(conn, cls["error_code"])
            policies["jev"] = policy
            cands = candidates.generate(sug, rule, retryable)
            _check_candidates(cands, run, cls, sug, stop, ev["config"], prev, jt.blocked,
                              asis, rerun)
            stored = ledger.store_candidates(conn, fid, cands) if cands else []
            chosen = stored[0]["candidate_id"] if stored else None
            client = jev.from_env() if jev_client == "env" else jev_client
            lclient = llm_judge.from_env() if llm_client == "env" else llm_client
            if (client is not None or lclient is not None) and any(c["eligible"] for c in stored):
                evidence = jt.ranges(ev, cls) if hasattr(jt, "ranges") else None
                ladders = {c["candidate_key"]: candidates.ladder(c) for c in cands}

                def context_for(c: dict) -> dict:
                    return shadow.build_context(
                        run=run, cls=cls, signal_keys=[s[0] for s in signals],
                        max_tries=config.MAX_TRIES, group=group, candidate=c,
                        evidence=evidence, ladder=ladders.get(c["candidate_key"]),
                        graph=graph_context.facts(gctx, c["kind"]),
                        precedent=ledger.precedents(conn, ids.job_id, ids.job_run_id,
                                                    cls["error_code"], c, as_of, env=config.ENV))
                scores["jev"] = {}
                prompt = jev.GRAPH_PROMPT_VERSION if gctx else jev.PROMPT_VERSION
                if client is not None:
                    versions["jev"] = (client.model, prompt)
                suggestion = shadow.score(
                    conn, ledger, client, stored, context_for, policy, as_of, log,
                    prompt_version=prompt,
                    scores=scores["jev"])
                if lclient is not None:
                    # A local model, same question, same state; its scores are stored apart
                    # and the suggestion above stays Jev's. Its own policy row, if it has
                    # one, is read by the promotion gate below.
                    lpolicy = ledger.active_policy(conn, cls["error_code"], "llm")
                    policies["llm"] = lpolicy or {}
                    scores["llm"] = {}
                    versions["llm"] = (lclient.model, lclient.prompt_version(bool(gctx)))
                    shadow.score(
                        conn, ledger, lclient, stored, context_for, lpolicy or policy, as_of,
                        log, prompt_version=versions["llm"][1],
                        judge=llm_judge.JUDGE, budget_s=lclient.time_budget_s,
                        scores=scores["llm"])
            if config.MODEL in promotion.MODES and stored:
                # Bind replay approval to the exact model that produced these scores.
                by_key = {c["candidate_key"]: c for c in cands}

                def model_features(c: dict) -> dict:
                    f = model.features(
                        run=run, cls=cls, signal_keys=[s[0] for s in signals], candidate=c,
                        precedent=ledger.precedents(conn, ids.job_id, ids.job_run_id,
                                                    cls["error_code"], c, as_of, env=config.ENV,
                                                    verified_only=True),
                        group=group, provenance=ledger.error_provenance(conn, cls["error_code"]),
                        rerun_safe=safety, max_tries=config.MAX_TRIES, asis_retries=asis,
                        ladder=candidates.ladder(by_key.get(c["candidate_key"]) or c),
                        env=config.ENV, input_rows=input_rows,
                        verified_retry=bool(proof) and not hold)
                    size_features[c["candidate_id"]] = f
                    return f
                mpolicy = ledger.active_policy(conn, cls["error_code"], "model")
                policies["model"] = mpolicy or {}
                scores["model"] = {}
                version = model.score_shadow(conn, ledger, stored, model_features, as_of,
                                             mpolicy or policy, log, scores=scores["model"])
                if version:
                    versions["model"] = (version, model.FEATURE_VERSION)
        except Exception as exc:           # noqa: BLE001 - shadow never changes the outcome
            log(f"shadow scoring skipped, the rule's answer stands - {type(exc).__name__}: {exc}")
            try:
                conn.rollback()
            except Exception:              # noqa: BLE001
                pass

        # The promotion gate (docs/judges.md): in suggest a judge's rejection of the rule's
        # re-run escalates it; in auto a candidate must also be accepted. The code's own
        # checks and the rerun-safety hold have run: `stop` is already set where they
        # refused, and the gate is not asked then. It can only escalate.
        gate = promotion.Gate()
        if (not stop and not record_only and not stepdown and stored
                and sug.get("action") != rules.ESCALATE):
            try:
                gate = promotion.gate({j: p for j, p in policies.items() if p}, scores, stored,
                                      versions, cls["error_code"])
            except Exception as exc:       # noqa: BLE001 - a gate that fails leaves the rule
                log(f"promotion gate skipped, the rule's answer stands - "
                    f"{type(exc).__name__}: {exc}")
            if gate.stop:
                stop = gate.stop
        gated = bool(gate.stop)
        if gated:
            policy = policies[gate.judge]

        scaled = None
        if (not stepdown and stored and sug.get("action") == rules.ADJUST
                and (not stop or gated) and oom_retry.limit_mib()
                and getattr(jt, "memory_setting", lambda p: False)(sug["suggest_path"])):
            stop, scaled, lifted = _memory_retry(
                jt, cls, sug, proof, stop, gate, scores, stored, versions, policies,
                size_features.get(stored[0]["candidate_id"]), cands[0].get("rule_snapshot"))
            if lifted:
                gate, gated = promotion.Gate(), False
                policy = ledger.active_policy(conn, cls["error_code"])
            if scaled and scaled != sug["suggest_to"]:
                sug = {**sug, "suggest_to": scaled}
                if not record_only:
                    governed = governor.check(conn, run, cls, sug, log, ledger)
                    stop = governed.reason if governed else stop
                stop = stop or jt.blocked(ev["config"], sug["suggest_path"], scaled)
                if not stop:
                    extra = {**cands[0], "to_value": scaled, "eligible": True,
                             "ineligible_reason": None, "position": len(stored) + 1}
                    extra["candidate_key"] = candidates.key(extra)
                    stored = ledger.store_candidates(conn, fid, [extra])
                    chosen = next(c["candidate_id"] for c in stored
                                  if c["candidate_key"] == extra["candidate_key"])

        action = rules.ESCALATE if stop else sug["action"]
        applied = delay_s = override = None
        # May the scheduler's own retries go ahead although the remediator does not act?
        # A safety hold, an operator's pause, a judge the owner switched on and positive
        # evidence say no. Budgets and the automatic trip limit the remediator's own runs.
        marked = marked_safe_to_rerun(safety, snapshot)
        airflow_decides = bool(
            stop and not config.STRICT and not hold and not gate.stop
            and not (proof and snapshot != outputs)
            and not (governed and governed.kind == "paused")
            and not risk_evidence(cls, _written(jt, ev, cls), safety, write_seen, marked))
        # A person's pause also covers a failure whose re-run the rules wanted and
        # something else refused first
        if airflow_decides and not record_only and sug.get("action") != rules.ESCALATE:
            held_by = next((p for p in ledger.govern_snapshot(
                conn, run.workflow_id or "", cls["error_code"], config.ENV,
                max(config.TRIP_WINDOW_S, 1))["pauses"] if p["source"] != "auto"), None)
            if held_by:
                airflow_decides = False
                stop = (f"paused: {held_by.get('reason') or 'by a person'}; not re-run, "
                        f"`remediator resume` ends a pause")
        if stop:
            reason = stop
            if stepdown:
                reason = (f"{stop} (the attempt was a step-down of {sug['suggest_path']} to "
                          f"{sug['suggest_from']}; {sug['suggest_to']} stays kept)")
            if cls.get("note"):
                reason = f"{reason} ({cls['note']})"
            if scaled is None and gate.stop and gate.judge == "model" and stored:
                reason += _size_note(size_features.get(stored[0]["candidate_id"]))
            log(f"escalate: {reason}")
        elif stepdown:
            # No override is written: the kept one is still there and applies again.
            applied = {sug["suggest_path"]: sug["suggest_to"]}
            reason = (f"step-down of {sug['suggest_path']} to {sug['suggest_from']} failed "
                      f"({cls['error_code']}): retrying with the kept {sug['suggest_to']}")
            log(reason)
        elif action == rules.ADJUST:
            if not record_only:
                override = (sug["suggest_path"], sug["suggest_to"])
            applied = {sug["suggest_path"]: sug["suggest_to"]}
            reason = "retrying with the adjustment"
            log(f"{'would override' if record_only else 'override'} {sug['suggest_path']} "
                f"{sug['suggest_from']} → {sug['suggest_to']}")
        elif action == rules.RETRY_AFTER:
            delay_s = sug["delay_s"]
            reason = f"retrying as-is after {delay_s}s"
            log(reason)
        else:
            reason = "retrying as-is"
            log(reason)
        if note:
            reason = f"{reason} ({note})"
            log(note)
        # For whoever looks at it next; a suggestion that nothing here reads.
        advised = (advice.advise(jt.name, ev, cls, reason, log)
                   if stop or cls["error_code"] == "unknown" else None)
        # This local history stays out of model prompts and cannot change the decision.
        if stop and (gctx or {}).get("reviewed_fix"):
            reason += f" ({gctx['reviewed_fix']})"

        row, made = ledger.decide(conn, fid, {
            "action": action, "reason": reason,
            "decided_by": gate.judge if gated else "rule",
            "mode": ("observe" if record_only else gate.mode if gated
                     else _strongest_mode(policies) if policies else "shadow"),
            "policy_id": policy["policy_id"] if policy else None,
            "candidate_id": None if stop else chosen, "suggestion_id": suggestion,
            "error_code": cls["error_code"], "failure_mode": cls.get("failure_mode"),
            "classifier_ver": jt.classifier_version, "override": override,
            "original": sug.get("original") if action == rules.ADJUST else None,
            "stepdown": stepdown,
            "oom_retry": ((sug["suggest_path"], sug["suggest_from"], sug["suggest_to"],
                           run.attempt) if scaled and override else None),
            "rerun_safe": safety if rerun else None, "rerun_refused": refused,
            "rerun_evidence": write_seen, "output_snapshot": snapshot,
            "delay_s": delay_s, "observe_window_s": config.OBSERVE_WINDOW_S,
            "env": config.ENV, "usage": (ev["state"], *jt.usage(ev)), "advice": advised,
            "airflow_decides": airflow_decides,
            # An outage outlasts a short retry_delay: a marked task waits the rule's time
            "wait_s": sug.get("delay_s") if marked and sug.get("action") == rules.RETRY_AFTER
            else None})
        if not made:                       # another call decided this failure first
            return _from_row(row, fid)
        text = advised["text"] if advised else None
        # Nothing is told while Airflow still has retries, except a budget or a trip,
        # which is one message per window and reports many jobs failing at once
        waits = may_wait and marked and sug.get("action") == rules.RETRY_AFTER
        if not record_only and (not (airflow_decides and (retries_left or waits))
                                or (governed and governed.key)):
            _tell(conn, run, cls, row, fid, action, reason, refused, group, text, log,
                  getattr(jt, "own_alert", lambda c: True)(cls), governed)
        return Decision(not stop, with_advice(reason, text), cls["error_code"], fid, applied,
                        action, delay_s, row["decision_id"],
                        group["incident_id"] if group else None,
                        alert=(not (group and group["incident_id"] and not group["alert"])
                               and getattr(jt, "own_alert", lambda c: True)(cls)),
                        advice=text, airflow_decides=airflow_decides,
                        wait_s=sug.get("delay_s") if marked
                        and sug.get("action") == rules.RETRY_AFTER else None)
    finally:
        conn.close()


def stop_unit(run: RunIdentity, log=print) -> bool:
    """Stop the unit this attempt submitted, if it is still running.

    For the scheduler adapter, after judge(): an attempt the scheduler gave up on (its
    deadline passed, or the job never started) leaves a job that still runs or still
    waits in a queue. A re-run next to it would be two writers of one output, and a
    queued one would start later with nobody waiting for it. The failure and its
    evidence are in the ledger by then, which is why this is not part of judge():
    stopping deletes what the job type collects from.

    A unit that has ended is not touched; it is kept for its evidence, as before.

    Returns:
        True if a running unit was stopped; False if there was nothing to stop, or the
        job type cannot stop units.

    Raises:
        Whatever the job type raises when the unit could not be stopped. It may still be
        running: the adapter must not start a re-run.
        SourceUnavailable: if the unit could not even be looked for. Whether it runs is
            then not known.
    """
    if not run.identified:
        return False
    jt = jobtypes.get(run.job_type)
    stop = getattr(jt, "stop", None)
    app = jt.find(run, strict=True) if stop else None
    if not app or not stop(app):
        return False
    log(f"stopped {app}: it was still running; its evidence is stored")
    return True


def cleanup_verdict(unit: dict, record: dict | None, now: datetime.datetime,
                    retention_s: float, classified: bool = False) -> str | None:
    """Say why a unit must be kept, or None if it is done with and may be deleted.

    A unit is done with when all of this holds:

        it has ended             its state is final; one that runs, is being submitted
                                 or has no state yet is never touched
        the ledger is done with it   a unit that completed is the unit of an attempt
                                 recorded as COMPLETED; any other has its failure stored
                                 and a decision made on it. A unit the ledger does not
                                 know was submitted by someone else, or is not judged yet
        it is old enough         it ended at least retention_s ago

    Args:
        unit: an entry of JobType.units().
        record: what ledger.unit_records() holds for it, or None.
        classified: a failure that is stored but was never decided on also counts
            (collected by `remediator classify`, or by the safety net for an attempt
            whose worker died; neither is ever decided on).
    """
    if not unit.get("ended"):
        return f"it has not ended (state '{unit.get('state') or 'none'}')"
    record = record or {}
    if unit.get("state") == "COMPLETED" and not record.get("failure_id"):
        if record.get("attempt_state") != "COMPLETED":
            return "no attempt in the ledger recorded it as completed"
    elif not record.get("failure_id"):
        return "its failure is not in the ledger: not judged yet"
    elif not record.get("decision_id") and not classified:
        return "its failure is stored but no decision was made on it"
    try:
        ended = datetime.datetime.fromisoformat((unit.get("ended_at") or "").replace("Z", "+00:00"))
    except ValueError:
        return "when it ended is not known"
    if ended.tzinfo is None:
        ended = ended.replace(tzinfo=datetime.timezone.utc)
    age_s = (now - ended).total_seconds()
    if age_s < retention_s:
        return (f"it ended {age_s / 86400:.1f} day(s) ago; kept for "
                f"{retention_s / 86400:g}")
    return None


def cleanup(job_type: str = "spark", retention_s: float | None = None, dry_run: bool = False,
            classified: bool = False, only: str | None = None, log=print) -> dict:
    """Delete what attempts that are done with left behind where they ran (for Spark on
    Kubernetes: SparkApplications and their driver and executor pods).

    Jobs are submitted so that a failed attempt's objects stay: they are the evidence a
    judgment reads. Once the judgment is in the ledger they are only kept for a human to
    look at, for retention_s. See cleanup_verdict() for what is deleted; the job type
    checks each unit once more before it deletes it (JobType.delete_unit).

    Args:
        retention_s: default REMEDIATOR_UNIT_RETENTION_DAYS.
        dry_run: delete nothing; report what would be deleted.
        classified: see cleanup_verdict().
        only: a shell pattern ('orders-daily-*'); units whose name does not match it
            are left out altogether.

    Returns:
        {deleted: [{name, pods}], kept: [{name, why}], failed: [{name, why}]}. `failed`
        are units a delete was tried on and refused; the others were still gone through.

    Raises:
        Whatever the job type raises when the units cannot be listed, and the ledger's
        errors: with either missing nothing is deleted.
    """
    jt = jobtypes.get(job_type)
    if retention_s is None:
        retention_s = config.UNIT_RETENTION_DAYS * 86400
    out: dict = {"deleted": [], "kept": [], "failed": []}
    list_units = getattr(jt, "units", None)
    units = [u for u in (list_units() if list_units else [])
             if not only or fnmatch.fnmatchcase(u["name"], only)]
    if not units:
        return out
    conn = ledger.connect()
    try:
        records: dict = {}
        for cluster in {u["cluster"] for u in units}:
            uids = [u["uid"] for u in units if u["cluster"] == cluster and u.get("uid")]
            records.update({(cluster, *key): r
                            for key, r in ledger.unit_records(conn, cluster, uids).items()})
    finally:
        conn.close()
    now = _now()
    for u in sorted(units, key=lambda u: (u.get("ended_at") or "", u["name"])):
        why = cleanup_verdict(u, records.get((u["cluster"], u["namespace"], u.get("uid"))),
                              now, retention_s, classified)
        if why:
            out["kept"].append({"name": u["name"], "why": why})
            continue
        try:
            done = jt.delete_unit(u, dry_run=dry_run)
        except Exception as exc:        # one refused delete must not stop the others
            out["failed"].append({"name": u["name"], "why": str(exc)})
            log(f"could not delete {u['name']}: {exc}")
            continue
        if not done["deleted"]:
            out["kept"].append({"name": u["name"], "why": done["why"]})
            continue
        out["deleted"].append({"name": u["name"], "pods": done["pods"]})
        log(f"{'would delete' if dry_run else 'deleted'} {u['name']} ({u['state']}, ended "
            f"{u['ended_at']}) and {len(done['pods'])} pod(s)")
    return out


def observe(run: RunIdentity, log=print) -> None:
    """Judge one failed attempt for the record only.

    The failure, its candidates and the decision the rules would have made are stored
    (decision.mode 'observe'). Nothing comes back to the caller, no override is
    written, and no model is called: there is no path from here to what the scheduler
    does next. The scheduler's own next attempt is not this decision being executed, so
    the decision's outcome is never filled in from it; it closes as 'unobserved'.

    This is not Jev's "shadow". In shadow mode the rule's decision is returned and
    followed, and only the model's scores are kept aside.

    Raises:
        NoRunIdentity: if the scheduler gave no run id.
    """
    judge(run, log, jev_client=None, llm_client=None, record_only=True)
