"""Exceptions raised by the remediator. All are ordinary exceptions: this code runs
inside a scheduler's worker, where SystemExit would end the worker process."""


class RemediatorError(Exception):
    """Base class for the remediator's own errors."""


class JobNotFound(RemediatorError):
    """The failed job's record (for Spark, the SparkApplication) does not exist."""


class NoRunIdentity(RemediatorError):
    """The scheduler gave no run id for the attempt, so it cannot be judged: it would
    share history and overrides with every other attempt like it."""
