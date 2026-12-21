"""Find the input row count of a failed attempt without asking the DAG author for anything.

The count is optional evidence: core.judge(input_rows=...) lets a verified size range
change a score (docs/classifier.md). Every source here is cheap, none is trusted
blindly, and a missing or odd answer is None, which is exactly what the judgment did
before this module existed.

Sources, first answer wins:

    1. a callback: `Remediate(..., input_rows=fn)` or REMEDIATOR_INPUT_ROWS_HOOK=
       "package.module:function"; called as fn(run, context), returns a count or None
    2. task metadata in the Airflow context: `params["input_rows"]`,
       `dag_run.conf["input_rows"]`, an XCom of the task under the key `input_rows`
    3. the task's own log, a line a task or `remediator spark-submit --input-rows`
       wrote before the failure: `remediator: input_rows=<n>`

Counts read from a failed Spark attempt's stage metrics are deliberately not a
source: a stage that died part way has read only part of its input, and a low count
would make a retry look safer than it is.

The count must be of the complete input the retry will read, measured before the retry
(a source count, a manifest, a partition listing). Report it only where record sizes
are comparable across runs of the workload.
"""
from __future__ import annotations

import importlib
import logging
import re

from remediator import config

log = logging.getLogger(__name__)

KEY = "input_rows"
MARK = "remediator"
LINE = re.compile(rf"^(?:{MARK}|spark-submit \S+): {KEY}=(\d{{1,18}})$")


def valid(value) -> int | None:
    """Return the count if it is a nonnegative 64-bit integer (or digits of one), else None.
    A bool, a float, a negative number or text with anything but digits is not a count."""
    if type(value) is str and value.isascii() and value.isdigit() and len(value) <= 18:
        value = int(value)
    if type(value) is int and 0 <= value < 2**63:
        return value
    return None


def line(count: int) -> str:
    """The task log line that reports a count."""
    if valid(count) is None:
        raise ValueError("input_rows must be a nonnegative 64-bit count")
    return f"{MARK}: {KEY}={count}"


def report(count: int, emit=print) -> None:
    """Write the count into the task log, for a task that knows it before it fails."""
    emit(line(count))


def _mapping(obj) -> dict:
    return obj if isinstance(obj, dict) else {}


def from_context(context, task_id: str | None = None) -> int | None:
    """Count from the task's metadata: params, then the DAG run's conf, then an XCom."""
    context = _mapping(context)
    for place in (_mapping(context.get("params")),
                  _mapping(getattr(context.get("dag_run"), "conf", None))):
        count = valid(place.get(KEY))
        if count is not None:
            return count
    ti = context.get("ti") or context.get("task_instance")
    pull = getattr(ti, "xcom_pull", None)
    if callable(pull):
        try:
            return valid(pull(task_ids=task_id or getattr(ti, "task_id", None), key=KEY))
        except Exception:                      # noqa: BLE001 - a missing XCom is no count
            return None
    return None


def from_log(records: list[dict]) -> int | None:
    """Last count a task wrote into its log (records as tasklog.records parses them)."""
    found = None
    for rec in records:
        m = LINE.match(str(rec.get("event") or "").strip())
        if m:
            found = valid(m.group(1))
    return found


def _log_count(run) -> int | None:
    from remediator.jobtypes import tasklog
    try:
        name = tasklog.find(run)
        return from_log(tasklog.read(name)) if name else None
    except Exception:                          # noqa: BLE001 - no log, no count
        return None


def hook():
    """The callback named by REMEDIATOR_INPUT_ROWS_HOOK ("module:function"), or None."""
    spec = (config.get("REMEDIATOR_INPUT_ROWS_HOOK", "") or "").strip()
    if not spec:
        return None
    try:
        module, _, name = spec.partition(":")
        fn = getattr(importlib.import_module(module), name)
        return fn if callable(fn) else None
    except Exception:                          # noqa: BLE001
        log.warning("REMEDIATOR_INPUT_ROWS_HOOK %r could not be loaded; ignored", spec)
        return None


def resolve(run, context=None, callback=None) -> int | None:
    """Return the input row count for this attempt, or None. Never raises."""
    try:
        fn = callback or hook()
        if fn is not None:
            try:
                count = valid(fn(run, context))
            except Exception as exc:           # noqa: BLE001 - user code
                log.warning("input_rows callback failed (%s); no count used", type(exc).__name__)
                count = None
            if count is not None:
                return count
        count = from_context(context, getattr(run, "task_id", None))
        if count is not None:
            return count
        return _log_count(run)
    except Exception:                          # noqa: BLE001
        return None


def options(run, context=None, callback=None) -> dict:
    """Keyword arguments for core.judge: {} when there is no count, so a judge that never
    heard of the argument (or a count that is not there) behaves as before."""
    count = resolve(run, context, callback)
    return {} if count is None else {KEY: count}
