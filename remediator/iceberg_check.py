"""The built-in commit check for Iceberg tables: `commit_check: iceberg`.

It asks the table's catalog for the table's snapshots and looks for one the failed
attempt committed. Spark's Iceberg writer puts the Spark application id into every
snapshot's summary (`spark.app.id`, and `app-id` next to `engine-name`), so:

    committed       a snapshot carries this attempt's application id
    not_committed   no snapshot does, and every snapshot committed while the attempt
                    ran names who wrote it: another application, or an engine that
                    is not Spark
    unknown         anything else: a snapshot from the attempt's time that does not say
                    who wrote it, an attempt with no application id that overlaps a
                    snapshot, no start time, a table or catalog that cannot be read

Without an application id only the time is left: no snapshot between the attempt's start
and its end is `not_committed`, a snapshot in between is `unknown`.

The catalog is read with PyIceberg (the `iceberg` extra), which is configured outside
the ledger, by its own environment variables or `.pyiceberg.yaml`: the first part of the
output's identifier is the catalog's name there, the rest the namespace and the table.

    lake.sales.orders    PYICEBERG_CATALOG__LAKE__URI=https://polaris.example/api/catalog
                         PYICEBERG_CATALOG__LAKE__WAREHOUSE=..., __CREDENTIAL=...

commit_check.py runs this module as a process of its own, so that a catalog that does
not answer is cut off by REMEDIATOR_COMMIT_CHECK_TIMEOUT_S:

    python -m remediator.iceberg_check --table=lake.sales.orders --app-id=spark-0123 \
        --started-at=2026-12-14T01:00:00Z --failed-at=2026-12-14T01:05:00Z

It prints why on one line and the answer on the last. Neither line names the table, the
catalog or anything the catalog said: the reason ends up in a decision.
"""
from __future__ import annotations

import argparse
import datetime as dt
import pathlib
import sys

from remediator import config

NOT_COMMITTED, COMMITTED, UNKNOWN = "not_committed", "committed", "unknown"
# Where a snapshot's summary names the application that committed it. Iceberg's Spark
# writer sets the first (SparkWrite), its environment context the second.
APP_ID_KEYS = ("spark.app.id", "app-id")
ENGINE_KEY = "engine-name"


def _when(value) -> dt.datetime | None:
    """Read a time as the collectors give it (ISO text or a datetime) into an aware
    datetime; a time without a zone is taken as UTC. None if it cannot be read."""
    if isinstance(value, dt.datetime):
        t = value
    else:
        text = str(value or "").strip()
        if not text:
            return None
        try:
            t = dt.datetime.fromisoformat(text[:-1] + "+00:00" if text[-1] in "zZ" else text)
        except ValueError:
            return None
    return t if t.tzinfo else t.replace(tzinfo=dt.timezone.utc)


def verdict(snapshots: list[dict], app_id: str | None, started_at=None, failed_at=None,
            skew_s: float | None = None) -> tuple[str, str]:
    """Say whether one of a table's snapshots was committed by the attempt.

    Args:
        snapshots: every snapshot the table's metadata still lists:
            [{timestamp_ms, summary: {str: str}}].
        app_id: the attempt's Spark application id, or empty.
        started_at, failed_at: when the attempt started and ended, or None.
        skew_s: how far the clock that stamped a snapshot (the writer's) may be off the
            one that timed the attempt; REMEDIATOR_ICEBERG_CLOCK_SKEW_S when None.

    Returns:
        (NOT_COMMITTED, COMMITTED or UNKNOWN; why).
    """
    skew = dt.timedelta(seconds=config.ICEBERG_CLOCK_SKEW_S if skew_s is None else skew_s)
    app_id = (app_id or "").strip()
    start, end = _when(started_at), _when(failed_at)

    def writer(s: dict) -> str | None:
        summary = s.get("summary") or {}
        return next((str(summary[k]) for k in APP_ID_KEYS if summary.get(k)), None)

    if app_id and any(writer(s) == app_id for s in snapshots):
        return COMMITTED, "a snapshot of the table carries this attempt's application id"
    if start is None:
        return UNKNOWN, "when the attempt started is not known"
    during = []
    for s in snapshots:
        try:
            at = dt.datetime.fromtimestamp(int(s["timestamp_ms"]) / 1000, dt.timezone.utc)
        except (KeyError, TypeError, ValueError, OverflowError, OSError):
            return UNKNOWN, "a snapshot of the table has no time"
        # The writer stamps a snapshot before it commits it, so none of the attempt's
        # is later than the attempt's end.
        if at >= start - skew and (end is None or at <= end + skew):
            during.append(s)
    span = "while the attempt ran" if end else "since the attempt started"
    if not app_id:
        # Only the time is left, and it cannot say whose a snapshot is.
        if end is None:
            return UNKNOWN, "the attempt has no application id and no end time"
        if during:
            return UNKNOWN, (f"{len(during)} snapshot(s) were committed {span}, and it has "
                             f"no application id to tell whose they are")
        return NOT_COMMITTED, f"no snapshot was committed {span}"
    unsigned = 0
    for s in during:
        engine = str((s.get("summary") or {}).get(ENGINE_KEY) or "").strip().lower()
        if writer(s) is None and engine in ("", "spark"):
            unsigned += 1
    if unsigned:
        return UNKNOWN, (f"{unsigned} snapshot(s) committed {span} do not say which "
                         f"application wrote them")
    return NOT_COMMITTED, (f"none of the {len(during)} snapshot(s) committed {span} is "
                           f"this application's")


def _load_catalog(name: str):
    """Open the PyIceberg catalog `name`, configured by PyIceberg's own settings."""
    from pyiceberg.catalog import load_catalog
    return load_catalog(name)


def snapshots_of(identifier: str, load=None) -> tuple[list[dict] | None, str]:
    """Read a table's snapshots from its catalog.

    Args:
        identifier: catalog.namespace.table (the namespace may have several parts).
        load: stands in for _load_catalog in tests.

    Returns:
        ([{timestamp_ms, summary}], "") or (None, why they could not be read).
    """
    parts = [p for p in (identifier or "").split(".")]
    if len(parts) < 3 or not all(parts):
        return None, "the output's identifier is not catalog.namespace.table"
    try:
        catalog = (load or _load_catalog)(parts[0])
    except ImportError:
        return None, "PyIceberg is not installed (the 'iceberg' extra)"
    except Exception as exc:               # noqa: BLE001
        return None, f"the catalog could not be opened ({type(exc).__name__})"
    try:
        table = catalog.load_table(tuple(parts[1:]))
        found = []
        for s in table.metadata.snapshots:
            summary = s.summary
            props = {}
            if summary is not None:
                extra = getattr(summary, "additional_properties", None)
                props = dict(extra if extra is not None else summary)
            found.append({"timestamp_ms": s.timestamp_ms, "summary": props})
        return found, ""
    except Exception as exc:               # noqa: BLE001
        # The message can name the table or the catalog's address: only the type is kept.
        return None, f"the table could not be read from its catalog ({type(exc).__name__})"


def check(identifier: str, app_id: str | None, started_at=None, failed_at=None,
          load=None) -> tuple[str, str]:
    """Ask the catalog whether the attempt committed to the table.

    Returns:
        (NOT_COMMITTED, COMMITTED or UNKNOWN; why).
    """
    if not (app_id or "").strip() and _when(started_at) is None:
        return UNKNOWN, "the attempt has no application id and no start time"
    snapshots, why = snapshots_of(identifier, load)
    if snapshots is None:
        return UNKNOWN, why
    return verdict(snapshots, app_id, started_at, failed_at)


# Started from any working directory, with or without the package installed: the
# directory this package is in is put on the path first.
_BOOT = ("import sys; sys.path.insert(0, sys.argv.pop(1)); "
         "from remediator.iceberg_check import main; sys.exit(main())")


def argv_for(output: dict, facts: dict) -> list[str]:
    """The command commit_check.py runs for one output. Every value is one argument
    behind its own `=`, so nothing an output is called can become an option."""
    argv = [sys.executable, "-c", _BOOT, str(pathlib.Path(__file__).resolve().parent.parent),
            f"--table={output.get('identifier') or ''}"]
    for option, fact in (("--app-id", "app_id"), ("--started-at", "started_at"),
                         ("--failed-at", "failed_at")):
        value = facts.get(fact)
        if isinstance(value, dt.datetime):
            value = value.isoformat()
        if value not in (None, ""):
            argv.append(f"{option}={value}")
    return argv


def main(argv: list[str] | None = None) -> int:
    """Print why, then the answer as the last line. Exits 0 whenever it answered."""
    p = argparse.ArgumentParser(prog="python -m remediator.iceberg_check",
                                description="Say whether a failed attempt committed a "
                                            "snapshot to an Iceberg table.")
    p.add_argument("--table", required=True, help="catalog.namespace.table")
    p.add_argument("--app-id", default="", help="the attempt's Spark application id")
    p.add_argument("--started-at", default="", help="ISO time the attempt started")
    p.add_argument("--failed-at", default="", help="ISO time the attempt ended")
    args = p.parse_args(argv)
    answer, why = check(args.table, args.app_id, args.started_at, args.failed_at)
    print(f"why: {why}")
    print(answer)
    return 0


if __name__ == "__main__":
    sys.exit(main())
