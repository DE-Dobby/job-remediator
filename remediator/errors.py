"""Exceptions raised by the remediator. All are ordinary exceptions: this code runs
inside a scheduler's worker, where SystemExit would end the worker process."""


class RemediatorError(Exception):
    """Base class for the remediator's own errors."""


class JobNotFound(RemediatorError):
    """The failed job's record (for Spark, the SparkApplication) does not exist."""


class SourceUnavailable(RemediatorError):
    """Where an attempt's evidence is kept (for Spark on Kubernetes, the cluster) could
    not be asked: it did not answer in time, refused the request, or no client could be
    built. Raised only where the caller asked for it (`strict`): a judgment must not be
    made on evidence that is missing because nobody could look."""


class NoRunIdentity(RemediatorError):
    """The scheduler gave no run id for the attempt, so it cannot be judged: it would
    share history and overrides with every other attempt like it."""
