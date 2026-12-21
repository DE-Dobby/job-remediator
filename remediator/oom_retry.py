"""One bigger retry after a confirmed out-of-memory failure, within a configured maximum.

This is the decision only: it knows no job type and no setting name. The job type says
whether a failure is a confirmed memory exhaustion (`memory_oom`) and whether the rule's
setting is a memory size (`memory_setting`); the rules say what the next step is; this
says whether a retry at that size (or a larger one, scaled to a batch bigger than any
that fit) is allowed. It never loosens a gate: the caller asks it only when every other
check has passed, and it can only hold, or raise the value up to the maximum.

Off unless REMEDIATOR_OOM_RETRY_MAX is set (a memory size with a unit, such as 8g). With
it set, a confirmed out-of-memory failure gets at most one retry per run, only when the
retried result can be verified (docs/oom-retry.md).
"""
from __future__ import annotations

import logging
import math

from remediator import config, model

log = logging.getLogger(__name__)


def limit_mib() -> float | None:
    """The configured maximum in MiB, or None: off. A value without a unit or that cannot
    be read is off too, with a warning, so a typo never allows a retry of any size."""
    text = (config.OOM_RETRY_MAX or "").strip()
    if not text:
        return None
    value = model.mib(text) if text[-1].isalpha() else None
    if value is None or not 0 < value < math.inf:
        log.warning("REMEDIATOR_OOM_RETRY_MAX=%r is not a memory size with a unit; "
                    "no automatic memory retry", text)
        return None
    return value


def _format(mib: float) -> str:
    """A size rounded up to whole 256 MiB, written as Spark reads it."""
    value = int(math.ceil(mib / 256 - 1e-9) * 256)
    return f"{value // 1024}g" if value % 1024 == 0 else f"{value}m"


def choose(proposed: str, *, limit: float, needed_mib: float | None = None,
           rule_top_mib: float | None = None) -> tuple[str | None, str | None]:
    """Return (the value to retry with, None) or (None, why a person must take it).

    Args:
        proposed: the rule's next step.
        limit: the configured maximum, MiB.
        needed_mib: an estimate of what the batch needs, when it is larger than the rule's
            step (a batch bigger than any size that fit).
        rule_top_mib: the rule's own ceiling (its ceiling and max_factor), which still
            applies to a scaled value.
    """
    step = model.mib(proposed)
    if step is None:
        return None, f"the next memory value {proposed!r} cannot be read"
    value = proposed if not needed_mib or needed_mib <= step else _format(needed_mib)
    size = model.mib(value)
    if size > limit:
        return None, (f"a retry needs {value}, above the maximum of {_format(limit)} "
                      f"(REMEDIATOR_OOM_RETRY_MAX)")
    if rule_top_mib and size > rule_top_mib and value != proposed:
        return None, f"a retry needs {value}, above the rule's own ceiling"
    return value, None
