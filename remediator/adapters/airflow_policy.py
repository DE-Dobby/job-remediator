"""Airflow cluster policy: attach the remediator to tasks without editing their DAGs.

Airflow calls a cluster policy's `task_policy(task)` for every task of every DAG it
loads, in the DAG processor and again in the worker that runs the task (both go
through DagBag.bag_dag; read in airflow/dag_processing/dagbag.py and
airflow/sdk/execution_time/task_runner.py, 3.3.2). The policy here gives a covered task
a `retry_policy`, the same hook the DAGs in dags/ set by hand:

    task_policy(task)    the cluster policy; installing the package registers it as an
                         Airflow plugin (adapters/airflow_plugin.py), so nothing is
                         copied into Airflow's config
    covers(...)          which tasks, and in which mode
    RemediateTask        the RetryPolicy a covered task gets

Which tasks (covers):

    REMEDIATOR_POLICY               off (default) | observe | act, for the deployment
    DAG tag `remediator`            the DAG's tasks are covered, in the deployment's mode
    DAG tag `remediator:observe`    covered, and only observed even where the
                                    deployment acts
    DAG tag `remediator:off`        not covered, whatever the settings say
    DAG tag `remediator:rerun-safe[:task_id]`   covered, and running the task again is
                                    harmless (docs/rerun-safety.md)
    REMEDIATOR_POLICY_INCLUDE       patterns of dag_id or dag_id.task_id covered
                                    without a tag; `*` is every task
    REMEDIATOR_POLICY_EXCLUDE       the same patterns, not covered; wins over a tag
                                    and an inclusion

A task that already has a retry_policy is never touched, so the DAGs that attach the
remediator themselves (RemediatedSparkJob with Remediate) run as before.

What a covered task gets. It is judged as job type `airflow_task`: from its own task
log, whatever the operator is. Nothing else about the task is changed.

    observe   the failure and the decision the rules would have made are stored
              (decision.mode 'observe'); Airflow's own retry settings decide
    act       the decision is followed. The task is failed without its remaining
              retries only on positive evidence that another run is risky or pointless
              (core.risk_evidence, verification holds, a manual pause). Where the
              remediator changes nothing and has no such evidence, the task's own
              retry settings decide, its retry_delay included

Whenever the failure cannot be judged (no run id, no failure in the task log within
REMEDIATOR_POLICY_LOG_WAIT_S, the ledger does not answer, anything raised), the answer
is RetryDecision.default(): the task's own retry settings, and one warning in the task
log says why and how to fix it. REMEDIATOR_STRICT=on holds the task instead wherever
the failure could not be shown safe. A policy can end a task's retries early; it cannot
add any.
"""
from __future__ import annotations

import logging
import re

from airflow.sdk import RetryDecision, RetryPolicy

from remediator import (config, core, input_size, recover, rules, sidejudge, spark_conf,
                        spark_submit)
from remediator.policy_scope import (ACT, OBSERVE, TAG, covers, managed_retry,  # noqa: F401
                                     _matches)
from remediator.adapters.airflow import (claim_retry, failure_logged, left_to_airflow,
                                         not_claimed, retry_delay, run_identity, signal_of,
                                         take_back, tell_held, use_airflow_log_dir)

log = logging.getLogger(__name__)

JOB_TYPE = "airflow_task"
UNKNOWN = "unknown"
POLL_S = 0.2
_told_unsupported = False


class BeforeRetry:
    """Run the execution gate before any existing pre-execute hook."""

    def __init__(self, previous=None):
        self.previous = previous

    def __call__(self, context):
        from remediator.adapters.airflow import before_retry
        if not recover.before_run(context):
            before_retry(context, task_log=True)
        if self.previous:
            self.previous(context)


def task_policy(task) -> None:
    """Give a covered task its retry policy. Never raises: an exception here would stop
    Airflow from loading the DAG."""
    try:
        if getattr(task, "retry_policy", None) is not None:
            return
        dag = task.get_dag() if hasattr(task, "get_dag") else getattr(task, "dag", None)
        mode = covers(task.dag_id, task.task_id, getattr(dag, "tags", None) or ())
        if mode == ACT:
            task._pre_execute_hook = BeforeRetry(getattr(task, "_pre_execute_hook", None))
        if mode:
            tags = getattr(dag, "tags", None) or ()
            task.retry_policy = RemediateTask(mode, task.dag_id, task.task_id,
                                              managed_retry(task.dag_id, task.task_id, tags))
        if mode == ACT and recover.window_s():
            _follow_success(task)
    except Exception:                          # noqa: BLE001
        log.warning("remediator cluster policy: task %s left as it is",
                    getattr(task, "task_id", "?"), exc_info=True)


def _follow_success(task) -> None:
    global _told_unsupported
    if not recover.supported() and not _told_unsupported:
        _told_unsupported = True
        log.warning("REMEDIATOR_RECOVER_FOR: this Airflow cannot reschedule from a retry "
                    "policy (3.4 and later can), so no task is kept alive past its retries")
    before = getattr(task, "on_success_callback", None) or []
    before = list(before) if isinstance(before, (list, tuple)) else [before]
    if recover.succeeded not in before:
        task.on_success_callback = [*before, recover.succeeded]


def _use_airflow_log_dir() -> None:
    use_airflow_log_dir()


# What remediator/spark_submit.py writes at the end of a run: the job is the name in it
SPARK_SUBMIT = re.compile(r"^spark-submit (\S+): (?:rc=|conf )")
# What `remediator spark-args` writes to stderr: the job is the name in it
SPARK_ARGS = re.compile(rf"^{re.escape(spark_submit.ARGS_MARK)} (\S+): ")


def _spark_job(run: core.RunIdentity) -> tuple[str, bool] | tuple[None, bool]:
    """Return (job name, whether the task applies the remediator's settings) if the attempt
    ran spark-submit, else (None, False).

    Through the wrapper (`remediator spark-submit`) or with `remediator spark-args` the task
    applies settings, and the job is the name given there. A plain spark-submit (a
    BashOperator, a subprocess) is judged as a Spark job too, under the task's id, but nothing
    it ran can take a setting: a decision to adjust one cannot be made for it."""
    try:
        from remediator.jobtypes import tasklog
        records = tasklog.read(tasklog.unit_name(run))
        for r in records:
            event = str(r.get("event") or "")
            m = SPARK_SUBMIT.match(event) or SPARK_ARGS.match(event)
            if m:
                return m.group(1), True
        if spark_conf.is_spark_task(records):
            return run.task_id or run.job, False
    except Exception:                          # noqa: BLE001 - then it is a plain task
        pass
    return None, False


class RemediateTask(RetryPolicy):
    """The retry policy of a task the cluster policy covers. Runs in the worker, after
    the task runner logged the failure and before the task's next state is decided."""

    def __init__(self, mode: str, workflow_id: str, task_id: str, managed: bool = False) -> None:
        """
        Args:
            mode: 'observe' or 'act'.
            workflow_id, task_id: the dag_id and task_id of the task it is attached to.
            managed: the task's re-runs are made by the remediator when Airflow has none
                left to give it (managed_retry).
        """
        self.mode = mode
        self.workflow_id = workflow_id
        self.task_id = task_id
        self.managed = managed

    def evaluate(self, exception, try_number, max_tries, context=None):
        """Judge the failure. Anything that goes wrong leaves it to the task's own retry
        settings. With REMEDIATOR_STRICT=on an acting policy holds it instead, unless
        REMEDIATOR_RERUN_UNKNOWN=allow. Observing never changes what Airflow does."""
        try:
            return self._evaluate(exception, try_number, context, max_tries)
        except Exception as exc:               # noqa: BLE001
            if self.mode == ACT and config.STRICT and not config.rerun_unknown_allowed():
                log.exception("remediator: not judged; held for a human "
                              "(REMEDIATOR_RERUN_UNKNOWN=%s)", config.RERUN_UNKNOWN)
                return RetryDecision.fail(
                    reason=f"not judged ({type(exc).__name__}: {exc}); no re-run is made "
                           f"for a failure nobody judged (REMEDIATOR_RERUN_UNKNOWN="
                           f"{config.RERUN_UNKNOWN})")
            log.debug("remediator: not judged", exc_info=True)
            return left_to_airflow(f"it could not judge this failure: "
                                   f"{type(exc).__name__}: {str(exc).strip()[:300]}")

    def _evaluate(self, exception, try_number, context, max_tries=None):
        run = run_identity(self.task_id, context, try_number, JOB_TYPE, self.workflow_id,
                           self.task_id)
        if not run.identified:
            log.info("remediator: no run id; the task's own retry settings apply")
            return RetryDecision.default()
        _use_airflow_log_dir()
        if not failure_logged(run):
            return left_to_airflow(f"no failure in the task log after "
                                   f"{config.POLICY_LOG_WAIT_S}s, so nothing was judged")
        job, applies = _spark_job(run)
        if job:
            # The task ran spark-submit: judge it as a Spark job from the same log, with the
            # settings the wrapper logged, or the ones read from where they were written down
            config.SPARK_COLLECTOR = ("airflow_api" if config.AIRFLOW_LOG_SOURCE == "api"
                                      else "airflow_log")
            run = run_identity(job, context, try_number, "spark", self.workflow_id,
                               self.task_id)
        if self.mode != ACT:
            d = core.judge(run, log=log.info, jev_client=None, record_only=True,
                           signal=signal_of(exception),
                           **input_size.options(run, context))
            log.info("remediator observed %s: the rules would %s (%s); the task's own "
                     "retry settings apply", d.error_code, d.action, d.reason)
            return RetryDecision.default()
        retries_left = max_tries is not None and try_number <= max_tries
        may_wait = bool(not retries_left and not job and recover.window_s()
                        and recover.supported())
        d = core.judge(run, log=log.info, signal=signal_of(exception),
                       retries_left=retries_left, may_wait=may_wait,
                       **input_size.options(run, context))
        if config.STRICT and d.error_code in (None, UNKNOWN) and not d.held:
            log.info("remediator: no rule knows this failure (%s); the task's own retry "
                     "settings apply", d.reason)
            return RetryDecision.default()
        if d.incident_id and not d.alert:
            log.info("incident %s was already reported; this failure adds no new alert",
                     d.incident_id)
        if not retries_left and not job:
            # A transient failure of a task marked safe may be waited out past its retries
            try:
                late = recover.plan(run, d, context, exception)
            except Exception as exc:           # noqa: BLE001
                log.warning("remediator: late recovery could not be planned (%s)",
                            type(exc).__name__)
                late = None
            if late:
                return late
            if may_wait and d.airflow_decides and d.wait_s:
                # judge() kept quiet expecting a wait that is not happening
                tell_held(run, d, "the task has no retries left and is not kept alive; "
                                  "its log says why")
        if d.airflow_decides:
            return left_to_airflow(d.reason, d, context, retries_left)
        if not d.retry:
            return RetryDecision.fail(reason=d.reason)
        if d.action == rules.ADJUST and job and not applies:
            # A plain spark-submit takes no setting from the remediator: re-running it would
            # run the same job again and spend an attempt on a decision nobody applies.
            why = ("this task runs spark-submit itself and takes no setting from the "
                   "remediator: call it through `remediator spark-submit`, or add "
                   "`$(remediator spark-args)` to its command (docs/small-team-setup.md)")
            if retries_left and not config.STRICT:
                take_back(d)
                return left_to_airflow(f"{d.reason}, but {why}", d, context, True)
            tell_held(run, d, why)
            return RetryDecision.fail(reason=f"not re-run ({d.reason}): {why}")
        if max_tries is not None and try_number > max_tries:
            return self._no_retries_left(run, d, exception)
        try:
            refused = claim_retry(run, d, context)
        except Exception as exc:
            if not config.STRICT:
                return left_to_airflow(f"{d.reason}, but the re-run could not be checked "
                                       f"({type(exc).__name__})", d, context, retries_left)
            return RetryDecision.fail(reason=f"Retry check failed ({type(exc).__name__})")
        if refused:
            return not_claimed(d, refused, context)
        return RetryDecision.retry(delay=retry_delay(d, context), reason=d.reason)

    def _no_retries_left(self, run: core.RunIdentity, d: core.Decision, exception):
        """The rules decided to re-run, but the task has no attempt left to do it with
        (`retries=0`, or all used): Airflow would fail it whatever this policy says.

        With managed retries on for the task (REMEDIATOR_MANAGED_RETRY, or the DAG tag
        `remediator:retry`) the re-run is queued for the side judge, which clears the task
        after the decision's delay (`remediator judge-pending --loop` must be running);
        the task fails now, the clear starts the next try. The rules, the declared outputs
        and REMEDIATOR_MAX_TRIES were all applied already. Otherwise a person is told what
        the rules would have done, and the task fails."""
        if not self.managed:
            why = ("the task has no retries left (retries=0) and the remediator does not "
                   "re-run it by itself (REMEDIATOR_MANAGED_RETRY, tag `remediator:retry`)")
            tell_held(run, d, why)
            return RetryDecision.fail(reason=f"not re-run ({d.reason}): {why}")
        try:
            queue_id = sidejudge.enqueue_decided(run, d, signal_of(exception))
        except Exception as exc:               # noqa: BLE001
            log.exception("could not queue the re-run of try %s", run.attempt)
            why = f"the re-run could not be queued ({type(exc).__name__})"
            tell_held(run, d, why)
            return RetryDecision.fail(reason=f"not re-run ({d.reason}): {why}")
        wait = f" after {d.delay_s}s" if d.delay_s else ""
        return RetryDecision.fail(reason=f"re-run by the remediator{wait}: the task has no retries "
                                         f"left, so the side judge clears it (queue_id={queue_id}; "
                                         f"{d.reason})")
