"""Output verification declared once per task, resolved for each run.

A declaration with `verify:` names the table with placeholders and says where the
independent expectation comes from (docs/verification.md):

    outputs:
      - identifier: lake.sales.orders_{ds_nodash}
        verify:
          expected: /data/manifests/orders_{ds}.json

Before each submission the wrapper fills the placeholders from that run alone and builds
the same contract a task could pass by hand. The result is checked as that contract is:
nothing is guessed, and whatever cannot be resolved holds the submission with the reason.

Placeholders: {ds}, {ds_nodash}, {run_id}, {conf.NAME} (the DAG run's conf),
{params.NAME}, and any NAME given with `--var NAME=VALUE` or `variables=`.
"""
from __future__ import annotations

import datetime
import hashlib
import importlib
import json
import os
import pathlib
import re
import subprocess
import sys

PLACEHOLDER = re.compile(r"\{([A-Za-z_][A-Za-z0-9_]*(?:\.[A-Za-z_][A-Za-z0-9_]*)?)\}")
SAFE_VALUE = re.compile(r"[A-Za-z0-9_.:+\-]+")
TABLE_PART = re.compile(r"[A-Za-z0-9_]+")
HOOK = re.compile(r"[A-Za-z_][\w.]*:[A-Za-z_]\w*")
SECONDS = 25
ANSWER = "remediator-table: "
KEYS = {"expected", "version", "create_like", "seconds"}


class Held(ValueError):
    """Verification cannot be set up for this run. The message says why and what to do."""


def placeholders(text: str) -> list[str]:
    return PLACEHOLDER.findall(text or "")


def problems(spec) -> str | None:
    """What is wrong with a `verify:` block as written, or None."""
    if not isinstance(spec, dict):
        return "verify must be a block with at least `expected:`"
    unknown = set(spec) - KEYS
    if unknown:
        return (f"verify has unknown key(s) {', '.join(sorted(map(str, unknown)))}; it takes "
                f"{', '.join(sorted(KEYS))}")
    for key in ("expected", "version", "create_like"):
        if key in spec and not (isinstance(spec[key], str) and spec[key].strip()):
            return f"verify.{key} must be text (quote a value that starts with a brace)"
    if "expected" not in spec:
        return ("verify.expected is missing: a manifest file written upstream, or a "
                "module:function that returns the expected rows")
    expected = spec["expected"]
    if not HOOK.fullmatch(expected) and not os.path.isabs(expected):
        return ("verify.expected must be an absolute file path or module:function, not "
                f"'{expected}'")
    seconds = spec.get("seconds", SECONDS)
    if type(seconds) is not int or not 2 <= seconds <= 120:
        return "verify.seconds must be a whole number from 2 to 120"
    return None


def _utc_date(value) -> str | None:
    if isinstance(value, str):
        try:
            value = datetime.datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            return None
    if not isinstance(value, datetime.datetime):
        return None
    if value.tzinfo:
        value = value.astimezone(datetime.timezone.utc)
    return value.strftime("%Y-%m-%d")


def variables(run, context=None, env=None, given=None) -> dict:
    """The values this run can fill placeholders with. Only the run's own context (or, for
    a command, the variables Airflow set for it) and what the caller passed."""
    env = os.environ if env is None else env
    context = context or {}
    out = {}
    if run.identified:
        out["run_id"] = run.run_key
    dag_run = context.get("dag_run")
    logical = context.get("logical_date") or getattr(dag_run, "logical_date", None)
    ds = _utc_date(logical or env.get("AIRFLOW_CTX_LOGICAL_DATE"))
    if ds:
        out["ds"], out["ds_nodash"] = ds, ds.replace("-", "")
    for prefix, values in (("conf", getattr(dag_run, "conf", None)),
                           ("params", context.get("params"))):
        if isinstance(values, dict):
            out.update({f"{prefix}.{k}": v for k, v in values.items()
                        if type(v) in (str, int)})
    out.update(given or {})
    return out


def _missing(name: str) -> str:
    if name in ("ds", "ds_nodash"):
        return (f"{{{name}}} has no value: this run has no logical date (a manual trigger "
                "may have none). Trigger with a logical date, or use {conf.NAME} and pass "
                "NAME when triggering")
    if name.startswith("conf."):
        return (f"{{{name}}} has no value: trigger the run with "
                f"--conf '{{\"{name[5:]}\": ...}}' (a BashOperator passes it as --var "
                f"{name}={{{{ dag_run.conf['{name[5:]}'] }}}})")
    if name.startswith("params."):
        return f"{{{name}}} has no value: the task has no param '{name[7:]}'"
    return f"{{{name}}} has no value: pass it as --var {name}=VALUE or variables="


def fill(template: str, values: dict, *, table: bool = False) -> str:
    """Return the template with every placeholder replaced by this run's value.

    Raises:
        Held: a value is missing or is not safe to put in a path or a table name.
    """
    def value(match):
        name = match.group(1)
        if name not in values:
            raise Held(_missing(name))
        text = str(values[name])
        if name == "run_id":          # readable, and two run ids never give one name
            digest = hashlib.sha256(text.encode()).hexdigest()[:8]
            return re.sub(r"[^A-Za-z0-9_]", "_", text) + "_" + digest
        if not SAFE_VALUE.fullmatch(text) or ".." in text:
            raise Held(f"{{{name}}} is '{text[:60]}', which cannot go into a name or a path")
        return text

    filled = PLACEHOLDER.sub(value, template)
    if table:
        parts = filled.split(".")
        if len(parts) < 3 or not all(TABLE_PART.fullmatch(p) for p in parts):
            raise Held(f"'{filled}' is not a table name of the form catalog.namespace.table "
                       "made of letters, digits and _ (write {ds_nodash}, not {ds})")
    return filled


def _digest_of(rows_or_digest, source: str) -> str:
    from remediator.verification import digest

    if isinstance(rows_or_digest, str) and re.fullmatch("[0-9a-f]{64}", rows_or_digest):
        return rows_or_digest
    if isinstance(rows_or_digest, list) and all(isinstance(r, dict) for r in rows_or_digest):
        try:
            return digest(rows_or_digest)
        except ValueError:
            raise Held(f"{source} has a record that cannot be compared: values must be "
                       "text, whole numbers, true/false or null") from None
    raise Held(f"{source} must give a list of rows or a 64-character digest")


def expectation(spec: dict, values: dict) -> tuple[str, str | None]:
    """Return (digest of the expected output, input version or None) from the source the
    declaration names. It is read before spark-submit starts.

    Raises:
        Held: the manifest or function is missing, fails, or gives something else.
    """
    source = spec["expected"]
    if HOOK.fullmatch(source):
        module, _, name = source.partition(":")
        try:
            function = getattr(importlib.import_module(module), name)
        except (ImportError, AttributeError):
            raise Held(f"expected '{source}' cannot be imported where the task runs: "
                       "put the module on the worker's Python path") from None
        try:
            answer = function(dict(values))
        except Exception as exc:               # noqa: BLE001 - the user's code
            raise Held(f"expected '{source}' raised {type(exc).__name__}") from None
        return _digest_of(answer, f"'{source}'"), None
    path = pathlib.Path(fill(source, values))
    try:
        data = json.loads(path.read_text())
    except FileNotFoundError:
        raise Held(f"the manifest {path} does not exist: the upstream step must write it "
                   "before this task runs") from None
    except (OSError, ValueError):
        raise Held(f"the manifest {path} cannot be read as JSON") from None
    if not isinstance(data, dict) or ("rows" in data) == ("digest" in data):
        raise Held(f"the manifest {path} needs exactly one of \"rows\" or \"digest\"")
    version = data.get("version")
    if version is not None and not (isinstance(version, str) and version.strip()):
        raise Held(f"the manifest {path}: \"version\" must be text")
    return _digest_of(data.get("rows", data.get("digest")), f"the manifest {path}"), version


def open_table(identifier: str, create_like: str | None = None):
    """Return the table this run writes, creating it empty from `create_like`'s schema and
    partitioning when it is declared and the table is not there yet.

    Raises:
        Held: the catalog cannot be read, or the table is not there.
    """
    from remediator.iceberg_check import _load_catalog

    catalog_name, *name = identifier.split(".")
    try:
        from pyiceberg.exceptions import NoSuchTableError, TableAlreadyExistsError
        catalog = _load_catalog(catalog_name)
        try:
            return catalog.load_table(tuple(name))
        except NoSuchTableError:
            if not create_like:
                raise Held(f"the table {identifier} does not exist: create it empty before "
                           "the task runs, or declare verify.create_like: a table with the "
                           "same columns") from None
        like_catalog, *like = create_like.split(".")
        if like_catalog != catalog_name:
            raise Held("verify.create_like must be in the same catalog as the table")
        try:
            model = catalog.load_table(tuple(like))
        except NoSuchTableError:
            raise Held(f"verify.create_like {create_like} does not exist") from None
        try:
            return catalog.create_table(tuple(name), schema=model.schema(),
                                        partition_spec=model.spec())
        except TableAlreadyExistsError:        # another process was first
            return catalog.load_table(tuple(name))
    except Held:
        raise
    except Exception as exc:                   # noqa: BLE001 - any catalog backend
        raise Held(f"the Iceberg catalog '{catalog_name}' cannot be used here "
                   f"({type(exc).__name__}): install job-remediator[iceberg] and set "
                   f"PYICEBERG_CATALOG__{catalog_name.upper()}__* where the task runs") from None


def _open_apart(seconds: int, target: str, create_like: str | None) -> str:
    """Return the table's uuid, read by open_table in a process of its own.

    The task's process is not used: inside an Airflow task, the SQLAlchemy models a catalog
    brings can set off Airflow's own, which cannot load there. A process can also be ended
    when the catalog does not answer.

    Raises:
        Held: the table cannot be opened, or nothing answered in time.
    """
    try:
        done = subprocess.run(
            [sys.executable, "-m", "remediator.declared"], capture_output=True, text=True,
            input=json.dumps([target, create_like]), timeout=seconds)
    except subprocess.TimeoutExpired:
        raise Held(f"the catalog did not answer within {seconds} s while opening "
                   f"{target}") from None
    lines = [line for line in done.stdout.splitlines() if line.startswith(ANSWER)]
    if not lines:
        raise Held(f"the table {target} could not be opened (the process that reads the "
                   f"catalog ended with code {done.returncode})")
    answer = json.loads(lines[-1][len(ANSWER):])
    if "held" in answer:
        raise Held(answer["held"])
    return answer["uuid"]


def build(run, spec: dict, template: str, values: dict) -> dict:
    """Return this run's contract: the one a task could pass as `verification=`."""
    bad = problems(spec)
    if bad:
        raise Held(bad)
    target = fill(template, values, table=True)
    expected, version = expectation(spec, values)
    if "version" in spec:
        version = fill(spec["version"], values)
    like = fill(spec["create_like"], values, table=True) if spec.get("create_like") else None
    table_uuid = _open_apart(spec.get("seconds", SECONDS), target, like)
    return {"run_key": run.run_key, "version": version, "target": target,
            "table_uuid": table_uuid, "expected": expected,
            "seconds": spec.get("seconds", SECONDS), "exclusive_final_append": True}


def _main() -> None:
    try:
        table = open_table(*json.load(sys.stdin))
        answer = {"uuid": str(table.metadata.table_uuid)}
    except Held as exc:
        answer = {"held": str(exc)}
    print(ANSWER + json.dumps(answer), flush=True)


if __name__ == "__main__":
    _main()
