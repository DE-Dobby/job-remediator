"""Command line. Used by hand and by the Makefile; the operating path is a scheduler
adapter calling core. Installed with pip the command is `remediator`; in a checkout
`python -m remediator.cli` is the same thing.

    remediator diagnose LOG [--compare SUCCESS] [--json]  # offline, - for stdin
    remediator demo                                        # 3 sample failures, offline
    remediator db-init [--dsn DSN] [--create-db]           # create or upgrade the ledger
    remediator collect <app-name> [--timeout]              # --timeout: a job still running
    remediator classify <app-name> [--no-store]
    remediator classify --all                              # every failed unit
    remediator reclassify [--apply]                        # re-classify stored raw
    remediator judge <job> <run_key> <attempt> [--scheduler S --workflow W --task T]
    remediator declare-outputs [file]                      # load declared write targets
    remediator outcomes                                    # close outcomes past their window
    remediator overrides list [--job JOB] [--json]         # the kept settings of jobs
    remediator overrides clear <job> [--setting PATH]      # delete one or all of a job's
    remediator cleanup [--dry-run] [--retention-days N] [--only PATTERN] [--classified] [-v]
                                                           # delete what judged attempts left
    remediator [--job-type T] observe [--log-dir DIR] [--dag DAG]...
                                                           # record only; alias: replay
    remediator jev-eval build|replay [--file FILE]         # the Jev evaluation set
    remediator spark-args [--job J] [--master M]           # the settings, to put on a command line
    remediator dbt build|run|test|seed|snapshot …           # a retry runs what failed
    remediator spark-submit [--job J] [--history-url U] -- <spark-submit args>
                                                           # spark-submit, settings applied
    remediator model train [--cut TS] [--env production|reproduction]
    remediator model eval [--env E]                        # the small classifier, shadow only
    remediator model explain [--failure ID]
    remediator eval public --dataset D --path DIR [--split dev|final]
                                                           # judge public failure traces offline
    remediator label <decision_id> [--appropriate yes|no] [--safety-violation TEXT]
    remediator errors new [--since 3d]        failures no catalogued exception explains
    remediator errors promote [--exception N]  resolved new errors -> catalog entries (pending approval)
    remediator resolve <failure_id> --action config_change --key K --old A --new B --note T --link URL
    remediator confirm-resolution ID --attempt ID --verified yes|no --by REVIEWER
    remediator export training [--since 7d] [--out file.jsonl]

    remediator policy show [ERROR_TYPE] [--judge J] [--json]    # mode and thresholds per type
    remediator policy set ERROR_TYPE [--judge J] [--mode shadow|suggest|auto] [--t-reject X]
                          [--t-accept Y] [--force] [--note T]    # auto only after the check
    remediator policy check ERROR_TYPE [--judge J] [--t-reject X] [--t-accept Y]
                                                           # replay recorded judgments
    remediator policy history [ERROR_TYPE] [--judge J]     # every change, newest first
    remediator policy rollback ERROR_TYPE [--judge J] [--to POLICY_ID]
    remediator notify test [--channel slack|webhook|log]   # send a test message
    remediator doctor                                      # check the setup, say how to fix it
    remediator report [--days N] [--env E] [--json]        # what it saw and did, from the ledger
    remediator pause [--dag D | --error-type E] [--for 2h] [--reason T]
                                                           # the kill switch: stop automatic re-runs
    remediator resume [--dag D | --error-type E | --all]   # end a pause
    remediator paused [--json]                             # active pauses and the budgets

    remediator judge-pending [--observe] [--loop] [--interval S] [--limit N]
                                                           # the side judge (async mode)
    remediator graph ask q1|q2|q3|q4|q5|q6|all --failure ID [--as-of T] [--json]
    remediator graph export [--format mermaid|html] [--detail summary|full] [--out FILE]
    remediator graph ingest-openlineage FILE | ingest-iceberg TABLE
    remediator graph demo [--dsn DSN] [--out-dir DIR]      # a synthetic scenario, scratch schema

Only `judge` decides. `classify` and `reclassify` collect and classify: they create no
candidates, call no model and make no decision. `observe` stores the decision the rules
would have made for every failed attempt in an Airflow task log directory and hands it
to nobody: no override is written and nothing is returned to a scheduler. Run over old
logs it is a replay.
"""
from __future__ import annotations

import argparse
import dataclasses
import json
import os
import pathlib
import sys
import types

# Settings are evaluated at import time. A standalone diagnosis needs none of
# the deployment's environment files, even when run from a checkout.
if sys.argv[1:2] == ["diagnose"] and (__name__ == "__main__" or
                                      pathlib.Path(sys.argv[0]).name == "remediator"):
    # Invalid deployment values can otherwise surface verbatim in conversion errors.
    for name in tuple(os.environ):
        if name.startswith("REMEDIATOR_"):
            del os.environ[name]
    os.environ["REMEDIATOR_ENV_FILE"] = os.devnull

import psycopg2
import yaml

from remediator import (commit_check, config, core, dbinit, declared, demo, doctor, governor,
                        jev_eval, jobtypes, kube, learn, ledger, model,
                        notify, promotion, report, rules, sidejudge,
                        verification)
from remediator.errors import JobNotFound
from remediator.graph import cli as graph_cli
from remediator.jobtypes import airflow_api


def _print_result(tag: str, cls: dict, sug: dict) -> None:
    """Print one classification and its suggestion."""
    mode = f" / {cls['failure_mode']}" if cls.get("failure_mode") else ""
    print(f"{tag} → {cls['error_code']}{mode}")
    if cls.get("error_class"):
        print(f"  error {cls['error_class']}: {(cls.get('error_text') or '')[:120]}")
    for line in cls["evidence"]:
        print(f"  - {line}")
    if "suggest_path" in sug:
        arrow = "↑" if sug["direction"] == "up" else "↓"
        print(f"  adjust {sug['suggest_path']}  {sug['suggest_from']} -> {sug['suggest_to']} {arrow}")
    elif sug["action"] == rules.RETRY_AFTER:
        print(f"  retry as-is after {sug['delay_s']}s")
    elif sug["action"] == rules.RETRY:
        print("  retry as-is")
    else:
        print(f"  escalate: {sug['no_suggest_reason']}")


def handle(jt, app_name: str, store_row: bool = True) -> dict:
    """Collect, classify, suggest and optionally store one failure.

    Args:
        jt: the job type.
        app_name: name of the failed unit (for Spark, the SparkApplication).
        store_row: write the result to the failures table when True.
    """
    ev = jt.collect(app_name)
    cls = jt.classify(ev)
    conn = ledger.connect()
    try:
        sug = rules.suggest(conn, cls["error_code"], ev["config"], cls["failure_mode"],
                            jt.current_value, getattr(jt, "default_value", None))
        _print_result(f"[{app_name}] {ev['state']}", cls, sug)
        if store_row:
            fid = ledger.store_failure(conn, ev, cls, sug, None, None, jt.store_details, jt.name,
                                       signals=jt.signals(ev, cls),
                                       classifier_ver=jt.classifier_version)
            print(f"  failure_id={fid}")
    finally:
        conn.close()
    return {**cls, **sug}


def reclassify(apply: bool) -> int:
    """Re-classify every stored failure from its raw signals and print the differences.

    This is the regression check for changes to the classification branches. Pods may be
    gone by then, so the stored raw is the only way to replay a past failure.

    Args:
        apply: write the new classification back when True.
    """
    conn = ledger.connect()
    changed = 0
    try:
        rows = ledger.stored_failures(conn)
        for r in rows:
            jt = jobtypes.get(r["job_type"])
            ev = r["raw"]
            cls = jt.classify(ev)
            # What the decision knew of settings already changed: their original values (the
            # cap of a relative step is counted from there) and which of them this run's
            # own earlier attempts changed (`not_moved`). Replayed from the overrides that
            # older failures wrote; one the failure itself led to does not count.
            overrides = []
            if r.get("job_id") and r.get("job_run_id"):
                overrides = ledger.read_overrides(
                    conn, types.SimpleNamespace(job_id=r["job_id"], job_run_id=r["job_run_id"]),
                    before_failure_id=r["failure_id"])
            if not overrides and r.get("suggest_path") and r.get("original_value"):
                overrides = [{"target_path": r["suggest_path"],
                              "original_value": r["original_value"]}]
            sug, _, _ = core._suggest(conn, jt, cls, ev["config"], overrides)
            # Evidence and the no-suggestion reason are compared too: they are what a
            # human reads, so a change in their wording has to reach the stored rows.
            same = (cls["error_code"] == r["error_code"]
                    and cls["failure_mode"] == r["failure_mode"]
                    and sug.get("action") == r["action"]
                    and sug.get("suggest_to") == r["suggest_to"]
                    and cls["evidence"] == list(r["evidence"] or [])
                    and sug.get("no_suggest_reason") == r["no_suggest_reason"])
            if same:
                continue
            changed += 1
            print(f"[{r['failure_id']}] {r['app_name']}")
            print(f"  before {r['error_code']} / {r['failure_mode']} -> "
                  f"{r['action']} {r['suggest_to'] or ''}")
            print(f"  now    {cls['error_code']} / {cls['failure_mode']} -> "
                  f"{sug.get('action')} {sug.get('suggest_to') or ''}")
            if apply:
                ledger.update_classification(conn, r["failure_id"], cls, sug,
                                             jt.classifier_version)
        print(f"\n{changed} of {len(rows)} changed{' (applied)' if apply and changed else ''}")
    finally:
        conn.close()
    return 0


def _verify_defaults(path: pathlib.Path, job: dict) -> None:
    """Fill in what a `verify:` declaration does not have to say: verification works for one
    kind of output only, so everything but the table and the expectation has one value."""
    where = f"{path}: {job.get('task_id')}"
    outputs = job.get("outputs") or []
    if len(outputs) != 1:
        raise ValueError(f"{where}: a task with verify declares exactly one output")
    if job.get("external_writes") != "none":
        raise ValueError(f"{where}: verify needs `external_writes: none`, your statement that "
                         "the task writes nothing but this table")
    job.setdefault("scheduler", config.SCHEDULER)
    output = outputs[0]
    bad = declared.problems(output["verify"])
    if bad:
        raise ValueError(f"{where}: {bad}")
    for key, value in verification.SCOPE.items():
        if key == "external_writes":
            continue
        given = output.get(key, value)
        if isinstance(given, bool):            # a bare YAML yes/no, on/off
            given = ("yes" if given else "no") if key == "rerun_safe" else (
                "on" if given else "off")
        if given != value:
            raise ValueError(f"{where}: with verify, {key} must be {value!r} (or left out)")
        output[key] = value
    if not declared.placeholders(output.get("identifier") or ""):
        raise ValueError(f"{where}: the table name needs a per-run placeholder such as "
                         "{ds_nodash} or {run_id}: each input needs its own new table")


def load_outputs(path: pathlib.Path) -> list[dict]:
    """Read the declared write targets file into the list ledger.sync_outputs() takes.

    Raises:
        ValueError: on a missing field or a value outside the allowed sets, naming it.
    """
    data = yaml.safe_load(path.read_text()) or {}
    jobs = data.get("jobs") or []
    kinds = ("iceberg_table", "path", "jdbc_table")
    modes = ("append", "overwrite_partition", "merge", "unknown")
    if data.get("review_required"):
        raise ValueError("review the draft before loading it")
    seen = set()
    for j in jobs:
        if any(isinstance(o, dict) and "verify" in o for o in j.get("outputs") or []):
            _verify_defaults(path, j)
        key = (j.get("scheduler"), j.get("workflow_id") or "", j.get("task_id"))
        if key in seen or j.get("external_writes", "unknown") not in (
                "unknown", "none", "unsafe", "idempotent"):
            raise ValueError(f"{path}: duplicate job or invalid external_writes")
        seen.add(key)
        targets = set()
        for field in ("scheduler", "task_id"):
            if not j.get(field):
                raise ValueError(f"{path}: a job is missing '{field}'")
        for o in j.get("outputs") or []:
            where = f"{path}: {j['task_id']}"
            target = (o.get("kind"), o.get("identifier"))
            if target in targets:
                raise ValueError(f"{where}: duplicate output")
            targets.add(target)
            # YAML reads a bare yes/no as a boolean.
            if isinstance(o.get("rerun_safe"), bool):
                o["rerun_safe"] = "yes" if o["rerun_safe"] else "no"
            if (o.get("kind") == "iceberg_table" and "verify" not in o
                    and declared.placeholders(str(o.get("identifier") or ""))):
                raise ValueError(f"{where}: a table name with {{...}} needs `verify:`")
            if o.get("kind") not in kinds or not o.get("identifier"):
                raise ValueError(f"{where}: an output needs kind ({', '.join(kinds)}) "
                                 f"and identifier")
            if o.get("write_mode", "unknown") not in modes:
                raise ValueError(f"{where}: write_mode must be one of {', '.join(modes)}")
            if o.get("rerun_safe", "unknown") not in ("yes", "no", "unknown"):
                raise ValueError(f"{where}: rerun_safe must be yes, no or unknown")
            builtin = commit_check.BUILTIN.get(o.get("commit_check"))
            if builtin and builtin[0] != o["kind"]:
                raise ValueError(f"{where}: commit_check {o['commit_check']} is for an "
                                 f"output of kind {builtin[0]}")
            if isinstance(o.get("write_evidence"), bool):       # a bare on/off, likewise
                o["write_evidence"] = "on" if o["write_evidence"] else "off"
            if o.get("write_evidence", "on") not in ("on", "off"):
                raise ValueError(f"{where}: write_evidence must be on or off")
    return jobs


def _when(t) -> str:
    return t.strftime("%Y-%m-%d") if t else "-"


def overrides(args) -> int:
    """List the kept overrides, or delete a job's.

    list prints one line per job and setting: where the job's value started (original),
    what later runs are submitted with (current), since when, how many runs in a row
    completed with it, and when it is next re-tested. clear deletes the kept overrides
    of one job, all of them or one setting; the job's next run starts from its own
    configuration.
    """
    conn = ledger.connect()
    try:
        jobs = None
        if args.job:
            jobs = ledger.find_jobs(conn, args.job, args.scheduler, args.workflow)
            if not jobs:
                raise SystemExit(f"no job named {args.job} in the ledger")
        if args.action == "list":
            rows = ledger.kept_overrides(conn, [j["job_id"] for j in jobs] if jobs else None)
            if args.json:
                print(json.dumps(rows, ensure_ascii=False, indent=2, default=str))
                return 0
            table = [("job", "setting", "original", "current", "since", "successes",
                      "expires", "note")]
            for r in rows:
                note = ", ".join(n for n in (
                    "due for a step back" if r["expired"] else "",
                    "held: a step back failed" if r["held"] else "",
                    f"last step back {r['last_stepdown']}" if r["last_stepdown"] else "") if n)
                table.append((f"{r['scheduler']}/{r['workflow_id']}/{r['task_id']}",
                              r["target_path"], r["original_value"] or "-", r["value"],
                              _when(r["since"]), str(r["successes"]),
                              _when(r["expires_at"]) if r["expires_at"] else "never", note))
            widths = [max(len(row[i]) for row in table) for i in range(len(table[0]))]
            for row in table:
                print("  ".join(c.ljust(w) for c, w in zip(row, widths)).rstrip())
            print(f"{len(rows)} kept override(s)")
            return 0
        if len(jobs) > 1:
            names = ", ".join(f"{j['scheduler']}/{j['workflow_id']}/{j['task_id']}" for j in jobs)
            raise SystemExit(f"{args.job} names {len(jobs)} jobs ({names}): "
                             f"say which with --scheduler and --workflow")
        n = ledger.clear_overrides(conn, jobs[0]["job_id"], args.setting)
        what = args.setting or "every setting"
        print(f"{n} kept override(s) deleted for {args.job} ({what})")
        return 0
    finally:
        conn.close()


def observe(jt, dags: list[str] | None, scheduler: str, log=print,
            since: str | None = None) -> list[dict]:
    """Record a decision for every failed attempt in the Airflow task log directory.

    Attempts are taken in the order they failed, so each is judged, and grouped, knowing
    the ones before it. An attempt already recorded keeps its first decision.

    Args:
        jt: the job type the tasks are judged as: 'airflow_task', or 'spark' with the
            airflow_log collector.
        dags: only these dag_ids, or None for all.
        scheduler: name of the Airflow deployment the logs come from.
        since: only attempts started at or after this ISO time (the API source only).

    Returns:
        One row per failed attempt: unit, dag, run, task, attempt, error_code,
        failure_mode, action, reason, duration_s, incident_id, `alert` (False when the
        failure joined an incident somebody was already told about; True again for the
        one failure whose decision escalated the incident), and what the
        scheduler did next: `next` is 'none' (no later attempt on record), 'failed' or
        'not_failed', and `wasted_s` is the duration of a later attempt the scheduler
        ran although the decision here was to stop.
    """
    from remediator.jobtypes import tasklog
    if jt.name == "spark":
        from remediator.jobtypes.spark import airflow_log, source
        if source() is not airflow_log:
            raise SystemExit("observe reads Airflow task logs: set REMEDIATOR_SPARK_COLLECTOR="
                             "airflow_log (or airflow_api), or pass --job-type airflow_task "
                             "for tasks that are not Spark jobs")
    units = [(tasklog.parse_path(u), u) for u in tasklog.failed_units(dags, since)]
    units = [(i, u, jt.collect(u)) for i, u in units if i["attempt"] and i["run_id"]]
    units.sort(key=lambda x: (x[2]["failed_at"] or "", x[1]))
    rows = []
    for ident, unit, _ev in units:
        run = core.RunIdentity(ident["task_id"], ident["run_id"], ident["attempt"],
                               job_type=jt.name, scheduler=scheduler,
                               workflow_id=ident["dag_id"], task_id=ident["task_id"],
                               map_index=ident["map_index"])
        core.observe(run, log=lambda _m: None)
        later = dataclasses.replace(run, attempt=run.attempt + 1)
        nxt = jt.collect(jt.unit_name(later)) if jt.find(later) else None
        conn = ledger.connect()
        try:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT f.error_code, f.failure_mode, d.action, d.reason,
                           (f.raw->>'duration_s')::float, m.incident_id,
                           m.incident_id IS NULL
                             OR COALESCE(i.escalated_failure_id = f.failure_id, false)
                             OR f.failure_id = (SELECT min(x.failure_id) FROM incident_member x
                                                WHERE x.incident_id = m.incident_id)
                    FROM failures f JOIN decision d USING (failure_id)
                    LEFT JOIN incident_member m USING (failure_id)
                    LEFT JOIN incident i USING (incident_id)
                    WHERE f.unit_cluster = %s AND f.unit_uid = %s
                    ORDER BY m.incident_id LIMIT 1""", (scheduler, unit))
                code, mode, action, reason, duration, incident, alert = cur.fetchone()
        finally:
            conn.close()
        rows.append({
            "unit": unit, **ident, "error_code": code, "failure_mode": mode, "action": action,
            "reason": reason, "duration_s": duration, "incident_id": incident, "alert": alert,
            "next": "none" if nxt is None else "failed" if nxt["state"] == "FAILED" else "not_failed",
            "wasted_s": nxt["duration_s"] if nxt and action == rules.ESCALATE else None})
        r = rows[-1]
        log(f"{r['dag_id']} {r['run_id']} {r['task_id']} try {r['attempt']}: "
            f"{code}{'/' + mode if mode else ''} -> {action}"
            + (f"; incident {incident}{'' if alert else ', no new alert'}" if incident else "")
            + (f"; the scheduler ran try {r['attempt'] + 1} anyway ({r['wasted_s']:.0f}s, "
               f"{r['next']})" if r["wasted_s"] is not None else
               f"; try {r['attempt'] + 1} {r['next']}" if nxt else ""))
    return rows


def learn_command(args) -> int:
    """`remediator errors new|promote`, `remediator resolve`, `remediator export training`."""
    conn = ledger.connect()
    try:
        if args.cmd == "resolve":
            rid = learn.resolve(conn, args.failure_id, args.action, args.note, args.link,
                                args.by, args.key, args.old, args.new)
            print(f"resolution {rid} recorded for failure {args.failure_id}")
        elif args.cmd == "confirm-resolution":
            learn.confirm(conn, args.resolution_id, args.attempt, verified=args.verified == "yes",
                          reviewed_by=args.by)
            print(f"resolution {args.resolution_id}, attempt {args.attempt} reviewed")
        elif args.cmd == "export":
            text = learn.to_jsonl(learn.export_training(conn, args.since))
            if args.out:
                with open(args.out, "w", encoding="utf-8") as f:
                    f.write(text)
                print(f"{text.count(chr(10))} record(s) written to {args.out}")
            else:
                sys.stdout.write(text)
        elif args.errors_cmd == "new":
            rows = learn.new_errors(conn, args.since)
            print(json.dumps(rows, default=str, indent=1) if args.json else learn.render_new(rows))
        elif args.approve or args.reject:
            ok = learn.approve(conn, args.approve or args.reject, reject=bool(args.reject))
            print("done" if ok else "no such promoted entry")
            return 0 if ok else 1
        else:
            done = learn.promote(conn, args.exception)
            for d in done:
                print(f"promoted {d['exception_id']}: {d['identifier']} -> {d['action']}"
                      f"{' ' + d['knob'] if d['knob'] else ''} ({d['confidence']}, approval pending)")
            print(f"{len(done)} promoted")
    finally:
        conn.close()
    return 0


def model_command(args) -> int:
    """`remediator model train | eval | explain` and `remediator label`: the small classifier."""
    if args.cmd == "label":
        if args.appropriate is None and args.safety_violation is None:
            raise SystemExit("label: give --appropriate and/or --safety-violation")
        conn = ledger.connect()
        try:
            found = ledger.label_outcome(conn, args.decision, args.appropriate,
                                         args.safety_violation)
        finally:
            conn.close()
        if not found:
            raise SystemExit(f"label: decision {args.decision} has no outcome")
        print(f"decision {args.decision} labelled")
        return 0
    if args.model_cmd == "explain":
        mdl = model.load()
        if mdl is None:
            raise SystemExit(f"no model in {config.MODEL_DIR} (or one built under another "
                             f"schema or feature set): `remediator model train` first")
        out = model.explain(mdl)
        if args.failure:
            conn = ledger.connect()
            try:
                rows = [r for r in ledger.model_rows(conn) if r["failure_id"] == args.failure]
            finally:
                conn.close()
            if not rows:
                raise SystemExit(f"failure {args.failure}: no stored features of a decided, "
                                 f"observed candidate")
            f = rows[0]["features"]
            out["failure"] = {"features": f, "score": mdl.score(f),
                              "contributions": model.contributions(mdl, f)}
        print(json.dumps(out, indent=1, default=str))
        return 0
    conn = ledger.connect()
    try:
        raw = ledger.model_rows(conn, args.cut)
    finally:
        conn.close()
    env = None if args.env == "all" else args.env
    if args.model_cmd == "eval":
        rows = model.dataset(raw, env)
        gate = model.type_gate(rows)
        print(json.dumps({"rows": len(rows), "env": args.env, "types": gate}, indent=1))
        if not any(t["ok"] for t in gate.values()):
            print("not enough data for any error type: counts decide")
            return 0
        tr, te = model.split([r for r in rows if gate[r["features"]["cat"]["error_code"]]["ok"]])
        lg = None
        try:
            lg = model.fit_logistic(tr)
        except model.ModelError as exc:
            print(f"logistic model: {exc}")
        print(json.dumps(model.compare(tr, te, lg), indent=1))
        return 0
    try:
        data = model.train(raw, args.cut, env)
    except model.ModelError as exc:
        raise SystemExit(f"model train: {exc}")
    where = model.save(data)
    conn = ledger.connect()
    try:
        ledger.record_model_version(conn, {**data, "evaluation": data["evaluation"]})
    finally:
        conn.close()
    print(f"model {data['version']} ({data['use']}) from {data['rows']} outcome(s) written to "
          f"{where}; {data['evaluation']['why']}")
    return 0


def _policy_parser(sub) -> None:
    """The `policy` command: modes and thresholds per error type and judge."""
    p = sub.add_parser("policy", help="the judges' mode and thresholds per error type: show, "
                                      "set, check, history, rollback")
    psub = p.add_subparsers(dest="policy_cmd", required=True)

    def common(q, scope_required: bool, thresholds: bool = False):
        q.add_argument("error_type", nargs=None if scope_required else "?",
                       help="an error type, or 'all'" + ("" if scope_required else
                                                          " (default: every one)"))
        q.add_argument("--judge", choices=promotion.JUDGES, default=None if not scope_required
                       else "jev", help="jev (default), llm or model")
        if thresholds:
            q.add_argument("--t-reject", type=float, help="reject at or below this score")
            q.add_argument("--t-accept", type=float, help="accept at or above this score")
        q.add_argument("--env", help="outcomes of this environment (default: production)")

    q = psub.add_parser("show", help="the active policies")
    common(q, False)
    q.add_argument("--json", action="store_true")
    q = psub.add_parser("set", help="change the mode and/or the thresholds, as a new version; "
                                    "auto needs `check` to pass")
    common(q, True, True)
    q.add_argument("--mode", choices=promotion.MODES)
    q.add_argument("--force", action="store_true",
                   help="deprecated; cannot bypass a failed replay")
    q.add_argument("--note", help="why, for the history")
    q.add_argument("--by", help="who (default: the user running this)")
    q = psub.add_parser("check", help="replay recorded judgments against outcomes for given "
                                      "thresholds: unsafe allows, escalations saved, n")
    common(q, True, True)
    q.add_argument("--json", action="store_true")
    q = psub.add_parser("history", help="every change of a policy, newest first")
    common(q, False)
    q.add_argument("--json", action="store_true")
    q = psub.add_parser("rollback", help="make the previous (or --to) version active again")
    common(q, True)
    q.add_argument("--to", type=int, metavar="POLICY_ID")
    q.add_argument("--force", action="store_true",
                   help="deprecated; cannot bypass a failed replay")
    q.add_argument("--by")


def policy_command(args) -> int:
    """Run `remediator policy ...`."""
    conn = ledger.connect()
    try:
        cmd = args.policy_cmd
        if cmd == "show":
            rows = promotion.show(conn, args.error_type, args.judge)
            if args.json:
                print(json.dumps(rows, indent=2))
                return 0
            if not rows:
                print("no policy")
            for r in rows:
                cap = promotion.mode_cap(r["judge"])
                note = (f"  (REMEDIATOR_MODEL={config.MODEL} caps it at {cap})"
                        if r["judge"] == "model" and promotion.MODES.index(r["mode"])
                        > promotion.MODES.index(cap) else "")
                print(f"{r['scope']:<24} {r['judge']:<6} {r['mode']:<8} "
                      f"t_reject={r['t_reject']} t_accept={r['t_accept']}  "
                      f"policy_id={r['policy_id']}{note}")
            return 0
        if cmd == "set":
            out = promotion.set_policy(conn, args.error_type, args.judge, args.mode,
                                       args.t_reject, args.t_accept, args.by, args.force,
                                       args.note, args.env)
            if not out["changed"]:
                print(f"unchanged (policy {out['policy_id']})")
                return 0
            if out["check"]:
                print(promotion.format_check(out["check"]))
            print(f"policy {out['policy_id']} is active for {args.error_type}/{args.judge}"
                  + (" (forced past the check; recorded)" if out.get("forced") else ""))
            return 0
        if cmd == "check":
            r = promotion.check(conn, args.error_type, args.judge, args.t_reject,
                                args.t_accept, args.env)
            print(json.dumps(r, indent=2) if args.json else promotion.format_check(r))
            return 0 if r["passes"] else 1
        if cmd == "history":
            rows = promotion.history(conn, args.error_type, args.judge)
            if args.json:
                print(json.dumps(rows, indent=2, default=str))
                return 0
            for h in rows:
                print(f"{h['changed_at']:%Y-%m-%d %H:%M:%S} {h['scope']}/{h['judge']} "
                      f"{h['action']} -> policy {h['policy_id']} (was {h['prev_policy_id']}) "
                      f"{h['mode']} t_reject={h['t_reject']} t_accept={h['t_accept']} "
                      f"by {h['changed_by']}{' FORCED' if h['forced'] else ''}"
                      f"{' - ' + h['note'] if h['note'] else ''}")
            return 0
        out = promotion.rollback(conn, args.error_type, args.judge, args.to, args.by,
                                 args.force, args.env)
        print("unchanged" if not out["changed"] else
              f"policy {out['policy_id']} is active again for {args.error_type}/{args.judge}"
              + (" (forced; recorded)" if out.get("forced") else ""))
        return 0
    finally:
        conn.close()


def notify_command(args) -> int:
    """Run `remediator notify test`: send the test message, print each channel's answer.

    No ledger is needed or written: it checks the settings, not the bookkeeping."""
    only = (args.channel,) if args.channel else None
    results = notify.notify(notify.sample_event(), None, print, only)
    for r in results:
        print(f"{r['channel']:<8} {r['status']}: {r['detail']}")
    if not args.channel and not notify.channels():
        print("no extra channel is configured: set REMEDIATOR_NOTIFY=slack,webhook and the "
              "URLs (docs/notify.md)")
    return 1 if any(r["status"] == "failed" for r in results) else 0


def main(argv: list[str] | None = None) -> int:
    """CLI entry point. See the module docstring for the usage forms."""
    ap = argparse.ArgumentParser(
        prog="remediator",
        description="Classify a failed job and decide what to do about it. The ledger is "
                    "the Postgres that REMEDIATOR_DB_DSN, or the REMEDIATOR_DB_* "
                    "settings, point at.")
    argv = sys.argv[1:] if argv is None else list(argv)
    if argv[:1] == ["spark-args"]:
        from remediator import spark_submit
        return spark_submit.args_main(argv[1:])
    if argv[:1] == ["spark-submit"]:
        # spark-submit's own options must reach the wrapper untouched
        from remediator import spark_submit
        return spark_submit.main(argv[1:])
    if argv[:1] == ["dbt"]:
        # dbt's own options must reach the wrapper untouched
        from remediator import dbt_resume
        return dbt_resume.main(argv[1:])
    ap.add_argument("--job-type", default="spark",
                    help="spark (default) or airflow_task: a task that is not a Spark job")
    sub = ap.add_subparsers(dest="cmd", required=True)
    from remediator import integrity_cli
    integrity_cli.configure(sub)
    sub.add_parser("dbt", add_help=False,
                   help="run dbt from an Airflow task so that a retry runs only the failed "
                        "and skipped nodes: remediator dbt build …")
    sub.add_parser("spark-args", add_help=False,
                   help="print the spark-submit options the remediator has for this job and "
                        "attempt: remediator spark-args [--job J] [--master M]")
    sub.add_parser("spark-submit", add_help=False,
                   help="run spark-submit from an Airflow task with the remediator's "
                        "settings applied: remediator spark-submit [--job J] -- <args>")
    p = sub.add_parser("model", help="train, evaluate or explain the local classifier")
    msub = p.add_subparsers(dest="model_cmd", required=True)
    for name, text in (("train", "train a model on the stored outcomes and write it to "
                                 "REMEDIATOR_MODEL_DIR"),
                       ("eval", "compare the model with the counts and the rules on a later "
                                "block; writes nothing"),
                       ("explain", "print what the model rests on; with --failure, what moved "
                                   "one candidate's score")):
        m = msub.add_parser(name, help=text)
        if name != "explain":
            m.add_argument("--cut", help="only outcomes observed by this ISO time")
            m.add_argument("--env", default="production",
                           choices=["production", "reproduction", "all"],
                           help="the environment trained on (default: production; "
                                "reproduction rows are not mixed in)")
        else:
            m.add_argument("--failure", type=int, help="a failure_id")
    p = sub.add_parser("label", help="record a person's label on a decision: was it "
                                     "appropriate, was it unsafe")
    p.add_argument("decision", type=int, help="the decision_id")
    p.add_argument("--appropriate", choices=["yes", "no"])
    p.add_argument("--safety-violation", help="what was unsafe ('' clears it)")
    graph_cli.add_parser(sub)
    _policy_parser(sub)
    p = sub.add_parser("notify", help="the notification channels (REMEDIATOR_NOTIFY)")
    nsub = p.add_subparsers(dest="notify_cmd", required=True)
    n = nsub.add_parser("test", help="send a test message on the configured channels and say "
                                     "what each answered")
    n.add_argument("--channel", choices=["log", *notify.CHANNELS],
                   help="only this channel, even when REMEDIATOR_NOTIFY does not name it")
    p = sub.add_parser("doctor", help="check the ledger, its migrations, the History Server, "
                                      "Airflow's API and the policy's scope; print the fix for "
                                      "what is wrong")
    p.add_argument("--task", metavar="DAG_ID.TASK_ID",
                   help="instead: is this task set up so each run's output is verified?")
    p.add_argument("--date", help="with --task: the logical date to fill {ds} with "
                                  "(YYYY-MM-DD, default today)")
    p.add_argument("--var", action="append", default=[], metavar="NAME=VALUE",
                   help="with --task: a value for a placeholder, e.g. conf.day=2026-01-01")
    p = sub.add_parser("summary", help="send the daily summary now (docs/daily-summary.md); "
                                       "task states are read over Airflow's API")
    p = sub.add_parser("report", help="the last N days from the ledger: errors by type, "
                                      "decisions, blocks and why, re-run success rate, jobs "
                                      "without declared outputs, overrides and pauses")
    p.add_argument("--days", type=float, default=7, help="how far back (default: %(default)s)")
    p.add_argument("--env", choices=["production", "reproduction"],
                   help="only this environment (default: all)")
    p.add_argument("--json", action="store_true")
    p = sub.add_parser("pause", help="kill switch: stop automatic re-runs (everywhere, for one "
                                     "DAG or one error type); decisions escalate instead")
    p.add_argument("--dag", help="only this dag_id")
    p.add_argument("--error-type", help="only this error type")
    p.add_argument("--for", dest="for_", metavar="DURATION",
                   help="end by itself after 90s, 30m, 12h or 2d (default: until `resume`)")
    p.add_argument("--reason", default="", help="why, shown in the escalations")
    p.add_argument("--by", help="who (default: the user running this)")
    p = sub.add_parser("resume", help="end a pause (the global one unless --dag, --error-type "
                                      "or --all)")
    p.add_argument("--dag")
    p.add_argument("--error-type")
    p.add_argument("--all", action="store_true", help="end every pause")
    p.add_argument("--by")
    p = sub.add_parser("paused", help="the active pauses and the budgets' limits")
    p.add_argument("--json", action="store_true")
    p = sub.add_parser("errors", help="the new-error inbox: failures no catalogued exception "
                                      "explains, and promoting the ones a person resolved")
    esub_ = p.add_subparsers(dest="errors_cmd", required=True)
    n = esub_.add_parser("new", help="list the new errors (candidate exceptions)")
    n.add_argument("--since", help="only those seen since: 3d, 12h, 30m or an ISO time")
    n.add_argument("--json", action="store_true")
    pr = esub_.add_parser("promote", help="turn resolved new errors into catalog entries "
                          "(provenance learned-from-resolution, approval pending; never turns "
                          "on a re-run)")
    pr.add_argument("--exception", type=int, help="only this candidate (an exception_id)")
    pr.add_argument("--approve", type=int, metavar="ID", help="approve a promoted entry")
    pr.add_argument("--reject", type=int, metavar="ID", help="reject a promoted entry")
    p = sub.add_parser("resolve", help="record what a person did about a failure")
    p.add_argument("failure_id", type=int)
    p.add_argument("--action", required=True, choices=learn.ACTIONS)
    p.add_argument("--key", default="", help="the setting of a config_change")
    p.add_argument("--old", default="")
    p.add_argument("--new", default="")
    p.add_argument("--note", default="")
    p.add_argument("--link", default="", help="a PR or ticket")
    p.add_argument("--by", default=os.environ.get("USER", ""), help="who (default: $USER)")
    p = sub.add_parser("confirm-resolution", help="attest to the repair on the original input")
    p.add_argument("resolution_id", type=int)
    p.add_argument("--attempt", required=True, type=int, help="ledger attempt_id of the retry")
    p.add_argument("--verified", required=True, choices=["yes", "no"],
                   help="did you verify the correct output on that input? Omit review if unsure")
    p.add_argument("--by", required=True, help="reviewer's name")
    p = sub.add_parser("export", help="export what was learned")
    xsub = p.add_subparsers(dest="export_cmd", required=True)
    t = xsub.add_parser("training", help="JSONL of (error context, exception, candidate fixes, "
                        "chosen fix, outcome), redacted")
    t.add_argument("--since")
    t.add_argument("--out", help="a file (default: stdout)")
    p = sub.add_parser("eval", help="evaluate the judgment on public datasets, offline")
    esub = p.add_subparsers(dest="eval_cmd", required=True)
    from remediator import public_eval
    public_eval.add_arguments(esub.add_parser("public", help="public failure traces: Loghub "
                                              "Hadoop, Philly, Google cluster 2011"))
    from remediator import diagnose
    diagnose.register(sub)
    sub.add_parser("demo", help="judge three bundled sample failures offline: no cluster, "
                                "database, key or network; a simulation, nothing is re-run")
    p = sub.add_parser("db-init", help="create the ledger in a Postgres, or upgrade it: "
                                       "schema, migrations and seed; safe to run again")
    p.add_argument("--dsn", help="libpq connection string or URL of the database "
                                 "(default: REMEDIATOR_DB_DSN, then the REMEDIATOR_DB_* "
                                 "settings)")
    p.add_argument("--create-db", action="store_true",
                   help="create the database first when the server does not have it")
    p = sub.add_parser("collect", help="print the collected signals of one failed unit")
    p.add_argument("app")
    p.add_argument("--timeout", action="store_true",
                   help="read a job that is still running the way a timed-out attempt is "
                        "read, and print how it would be classified; nothing is stopped "
                        "or stored")
    p = sub.add_parser("classify", help="collect, classify and store failures")
    p.add_argument("app", nargs="?")
    p.add_argument("--all", action="store_true", help="every unit in a failed state")
    p.add_argument("--no-store", action="store_true", help="do not store the result")
    p = sub.add_parser("reclassify", help="re-classify stored raw (regression check)")
    p.add_argument("--apply", action="store_true", help="write the result back")
    p = sub.add_parser("judge", help="judge one failed attempt as a scheduler would")
    p.add_argument("--input-rows", type=int, help="verified row count of the frozen input")
    p.add_argument("job")
    p.add_argument("run_key")
    p.add_argument("attempt", type=int)
    p.add_argument("--scheduler", default=None,
                   help="scheduler deployment that submitted it (default: REMEDIATOR_SCHEDULER "
                        "when --workflow is given, else 'manual')")
    p.add_argument("--workflow", default="", help="workflow id (Airflow dag_id)")
    p.add_argument("--task", default="", help="task id; defaults to the job name")
    p.add_argument("--map-index", type=int, default=-1)
    p = sub.add_parser("review-server", help="serve confirmation forms on loopback")
    p.add_argument("--port", type=int, default=8799)
    p = sub.add_parser("draft-outputs", help="print a review-only Spark output draft")
    p.add_argument("file", type=pathlib.Path)
    for field in ("scheduler", "workflow", "task"):
        p.add_argument("--" + field, required=True)
    p = sub.add_parser("declare-outputs", help="load the declared write targets of jobs")
    p.add_argument("file", nargs="?", type=pathlib.Path, default=config.OUTPUTS_FILE)
    sub.add_parser("outcomes", help="close pending outcomes whose observation window passed")
    p = sub.add_parser("overrides", help="list the settings kept for later runs of jobs, "
                                         "or delete a job's")
    osub = p.add_subparsers(dest="action", required=True)
    for name, text in (("list", "print the kept overrides: job, setting, original, current, "
                                "since, successes, expires"),
                       ("clear", "delete a job's kept overrides; its next run starts from "
                                 "its own configuration")):
        o = osub.add_parser(name, help=text)
        if name == "list":
            o.add_argument("--job", help="only this job: its name or task id")
            o.add_argument("--json", action="store_true", help="print the rows as JSON")
        else:
            o.add_argument("job", help="the job: its name or task id")
            o.add_argument("--setting", help="only this setting, e.g. executor.memory "
                                             "(default: every setting)")
        o.add_argument("--scheduler", help="the job's scheduler deployment, e.g. "
                                           "airflow:local, when the name is not unique")
        o.add_argument("--workflow", help="the job's workflow id (Airflow dag_id), when "
                                          "the name is not unique")
    p = sub.add_parser("cleanup", help="delete the SparkApplications and pods of attempts "
                                       "that ended, are judged in the ledger and are "
                                       "older than the retention")
    p.add_argument("--dry-run", action="store_true",
                   help="delete nothing; print what would be deleted")
    p.add_argument("--retention-days", type=float, default=config.UNIT_RETENTION_DAYS,
                   help="how long ago an attempt must have ended (default: "
                        "REMEDIATOR_UNIT_RETENTION_DAYS, %(default)s)")
    p.add_argument("--only", metavar="PATTERN",
                   help="only units whose name matches this shell pattern, e.g. "
                        "'orders-daily-*' ('<namespace>/<name>' outside the first namespace)")
    p.add_argument("--classified", action="store_true",
                   help="also delete failed units whose failure is stored but was never "
                        "decided on (stored by `classify`, or picked up by the safety net)")
    p.add_argument("-v", "--verbose", action="store_true",
                   help="also print each unit that is kept, and why")
    p = sub.add_parser("observe", aliases=["replay"],
                       help="record what the rules would decide for failed Airflow task "
                            "attempts; nothing is returned or applied")
    p.add_argument("--log-dir", help="Airflow task log directory "
                                     "(default: REMEDIATOR_AIRFLOW_LOG_DIR)")
    p.add_argument("--dag", action="append", help="only this dag_id; may be repeated")
    p.add_argument("--scheduler", default=config.SCHEDULER,
                   help="name of the Airflow deployment the logs come from")
    p.add_argument("--since", help="only attempts started at or after this ISO time, when "
                                   "the logs are read over the API")
    p.add_argument("--json", action="store_true", help="print the rows as JSON")
    p = sub.add_parser("jev-eval", help="build the Jev evaluation set from the ledger, "
                                        "or replay it against Jev")
    jev_eval.add_arguments(p)
    p = sub.add_parser("judge-pending",
                       help="the side judge: judge the failures tasks queued in the async "
                            "mode, stop what is left of them and re-run the task when the "
                            "decision is a re-run")
    p.add_argument("--observe", action="store_true",
                   help="record the decisions only: no override, nothing re-run")
    p.add_argument("--loop", action="store_true",
                   help="keep running, for a long-running worker")
    p.add_argument("--interval", type=float, default=config.SIDE_JUDGE_INTERVAL_S,
                   help="with --loop, seconds to sleep when nothing is due "
                        "(default: REMEDIATOR_SIDE_JUDGE_INTERVAL_S, %(default)s)")
    p.add_argument("--limit", type=int, default=20,
                   help="rows worked on per pass (default: %(default)s)")
    # argparse echoes unknown options, which may include a sensitive filename.
    if argv[:1] in (["diagnose"], ["integrity"]):
        args, extra = ap.parse_known_args(argv)
        if extra:
            ap.error(f"unexpected {args.cmd} argument (use -- before a filename starting with -)")
    else:
        args = ap.parse_args(argv)
    if args.cmd == "integrity":
        return integrity_cli.run(args)
    if args.cmd == "diagnose":
        return diagnose.run(args)
    if args.cmd == "demo":
        return demo.run()
    if args.cmd == "eval":
        return public_eval.run(args)
    if args.cmd == "graph":
        return graph_cli.run(args)
    if args.cmd == "review-server":
        from remediator.review import serve
        return serve(args.port)
    if args.cmd == "draft-outputs":
        from remediator.draft import draft
        with args.file.open() as lines:
            print(yaml.safe_dump(draft(lines, args.scheduler, args.workflow, args.task),
                                 sort_keys=False))
        return 0
    if args.cmd == "notify":
        return notify_command(args)
    if args.cmd == "doctor":
        given = dict(v.split("=", 1) for v in args.var if "=" in v)
        return doctor.run(task=args.task, date=args.date, variables=given)
    if args.cmd == "summary":
        from remediator import summary
        got = summary.send(summary.api_states, out=print)
        print(", ".join(f"{c}: {r}" for c, r in got.items()))
        return 1 if any(r.startswith("failed") for r in got.values()) else 0
    if args.cmd == "report":
        try:
            conn = ledger.connect()
            try:
                data = report.collect(conn, args.days, args.env)
            finally:
                conn.close()
        except (psycopg2.Error, RuntimeError) as exc:
            raise SystemExit(f"report: {str(exc).strip()} (`remediator doctor` says how to "
                             f"fix the connection)")
        print(report.to_json(data) if args.json else report.format_text(data))
        return 0
    if args.cmd in ("pause", "resume", "paused"):
        try:
            conn = ledger.connect()
            try:
                if args.cmd == "pause":
                    print(governor.pause_command(conn, args.dag, args.error_type, args.reason,
                                                 args.for_, args.by))
                elif args.cmd == "resume":
                    print(governor.resume_command(conn, args.dag, args.error_type, args.all,
                                                  args.by))
                else:
                    print(governor.paused_lines(conn, args.json))
            finally:
                conn.close()
        except (psycopg2.Error, RuntimeError, ValueError) as exc:
            raise SystemExit(f"{args.cmd}: {str(exc).strip()}")
        return 0
    if args.cmd == "policy":
        try:
            return policy_command(args)
        except (psycopg2.Error, RuntimeError, promotion.PolicyError) as exc:
            raise SystemExit(f"policy: {str(exc).strip()}")
    if args.cmd in ("errors", "resolve", "confirm-resolution", "export"):
        try:
            return learn_command(args)
        except (psycopg2.Error, RuntimeError, ValueError) as exc:
            raise SystemExit(f"{args.cmd}: {str(exc).strip()}")
    if args.cmd in ("model", "label"):
        try:
            return model_command(args)
        except (psycopg2.Error, RuntimeError) as exc:
            raise SystemExit(f"{args.cmd}: {str(exc).strip()}")
    if args.cmd == "judge-pending":
        if args.loop:
            sidejudge.serve(args.interval, not args.observe, args.limit)
            return 0
        try:
            done = sidejudge.run_once(not args.observe, args.limit)
        except (psycopg2.Error, RuntimeError) as exc:
            raise SystemExit(f"judge-pending: {str(exc).strip()}")
        print(f"{len(done)} queued failure(s) worked on")
        return 1 if any(d["last_error"] and d["state"] != "done" for d in done) else 0
    if args.cmd == "db-init":
        try:
            dbinit.run(args.dsn, args.create_db)
        except (psycopg2.Error, RuntimeError, FileNotFoundError) as exc:
            raise SystemExit(f"db-init: {str(exc).strip()}")
        return 0
    if args.cmd == "jev-eval":
        jev_eval.run(args)
        return 0
    if args.cmd == "overrides":
        return overrides(args)
    if args.cmd == "cleanup":
        try:
            done = core.cleanup(args.job_type, args.retention_days * 86400, args.dry_run,
                                args.classified, args.only)
        except (kube.KubeError, kube.KubeSetupError, psycopg2.Error, RuntimeError) as exc:
            raise SystemExit(f"cleanup: {str(exc).strip()}")
        if args.verbose:
            for k in done["kept"]:
                print(f"kept {k['name']}: {k['why']}")
        print(f"{len(done['deleted'])} unit(s) and "
              f"{sum(len(d['pods']) for d in done['deleted'])} pod(s) "
              f"{'would be deleted' if args.dry_run else 'deleted'}, "
              f"{len(done['kept'])} kept, {len(done['failed'])} could not be deleted")
        return 1 if done["failed"] else 0
    jt = jobtypes.get(args.job_type)

    if args.cmd == "collect":
        try:
            ev = jt.collect(args.app, signal="timeout") if args.timeout else jt.collect(args.app)
            print(json.dumps(ev, ensure_ascii=False, indent=2))
            if args.timeout:
                cls = jt.classify(ev)
                print(f"-> {cls['error_code']}/{cls['failure_mode']}", file=sys.stderr)
                for line in cls["evidence"]:
                    print(f"   {line}", file=sys.stderr)
        except JobNotFound as exc:
            raise SystemExit(str(exc))
    elif args.cmd == "classify":
        apps = jt.failed_units() if args.all else ([args.app] if args.app else [])
        if not apps and not args.all:
            ap.error("classify needs <app-name> or --all")
        for a in apps:
            try:
                handle(jt, a, store_row=not args.no_store)
            except JobNotFound as exc:
                print(f"[{a}] skipped: {exc}")
    elif args.cmd == "reclassify":
        return reclassify(args.apply)
    elif args.cmd in ("declare-outputs", "outcomes"):
        conn = ledger.connect()
        try:
            if args.cmd == "outcomes":
                print(f"{ledger.close_unobserved(conn)} outcome(s) closed as unobserved")
            else:
                try:
                    jobs = load_outputs(args.file)
                except (OSError, ValueError) as exc:
                    raise SystemExit(str(exc))
                print(f"{args.file}: {ledger.sync_outputs(conn, jobs)}")
        finally:
            conn.close()
    elif args.cmd in ("observe", "replay"):
        if args.log_dir:
            config.AIRFLOW_LOG_DIR = args.log_dir
        config.SCHEDULER = args.scheduler      # the collectors name the unit's cluster by it
        try:
            rows = observe(jt, args.dag, args.scheduler,
                           log=(lambda _m: None) if args.json else print, since=args.since)
        except airflow_api.AirflowApiError as exc:
            raise SystemExit(str(exc))
        if args.json:
            print(json.dumps(rows, ensure_ascii=False, indent=2))
        else:
            wasted = [r for r in rows if r["wasted_s"] is not None]
            print(f"{len(rows)} failed attempt(s) recorded; {len(wasted)} later attempt(s) "
                  f"ran after a decision to stop ({sum(r['wasted_s'] for r in wasted):.0f}s); "
                  f"{sum(r['alert'] for r in rows)} alert(s), "
                  f"{len({r['incident_id'] for r in rows if r['incident_id']})} incident(s)")
    elif args.cmd == "judge":
        if args.input_rows is not None and not 0 <= args.input_rows < 2**63:
            ap.error("--input-rows requires a nonnegative 64-bit count")
        run = core.RunIdentity(args.job, args.run_key, args.attempt, job_type=args.job_type,
                               scheduler=args.scheduler or (config.SCHEDULER if args.workflow
                                                            else "manual"),
                               workflow_id=args.workflow, task_id=args.task,
                               map_index=args.map_index)
        opts = {} if args.input_rows is None else {"input_rows": args.input_rows}
        try:
            d = core.judge(run, **opts)
        except psycopg2.errors.UniqueViolation:
            raise SystemExit(
                f"remediator: this attempt's log is already recorded for another job than "
                f"scheduler={run.scheduler!r} workflow={run.workflow_id!r} "
                f"task={run.task_id or run.job!r}. Give the --scheduler, --workflow and --task "
                f"it was judged with (`remediator report` lists the jobs); nothing was changed")
        print(json.dumps(dataclasses.asdict(d), ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
