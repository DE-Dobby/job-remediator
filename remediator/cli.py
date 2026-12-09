"""Command line. Used by hand and by the Makefile; the operating path is a scheduler
adapter calling core.

    python -m remediator.cli collect <app-name>
    python -m remediator.cli classify <app-name> [--no-store]
    python -m remediator.cli classify --all                # every failed unit
    python -m remediator.cli reclassify [--apply]          # re-classify stored raw
    python -m remediator.cli judge <job> <run_key> <attempt>
"""
from __future__ import annotations

import argparse
import dataclasses
import json
import sys

from remediator import core, jobtypes, ledger, rules
from remediator.errors import JobNotFound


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
                            jt.current_value)
        _print_result(f"[{app_name}] {ev['state']}", cls, sug)
        if store_row:
            fid = ledger.store_failure(conn, ev, cls, sug, None, jt.store_details, jt.name)
            print(f"  {'stored failure_id=' + str(fid) if fid else 'already stored'}")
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
            sug = rules.suggest(conn, cls["error_code"], ev["config"], cls["failure_mode"],
                                jt.current_value)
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
                ledger.update_classification(conn, r["failure_id"], cls, sug)
        print(f"\n{changed} of {len(rows)} changed{' (applied)' if apply and changed else ''}")
    finally:
        conn.close()
    return 0


def main(argv: list[str] | None = None) -> int:
    """CLI entry point. See the module docstring for the usage forms."""
    ap = argparse.ArgumentParser(prog="python -m remediator.cli")
    ap.add_argument("--job-type", default="spark")
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("collect", help="print the collected signals of one failed unit")
    p.add_argument("app")
    p = sub.add_parser("classify", help="collect, classify and store failures")
    p.add_argument("app", nargs="?")
    p.add_argument("--all", action="store_true", help="every unit in a failed state")
    p.add_argument("--no-store", action="store_true", help="do not store the result")
    p = sub.add_parser("reclassify", help="re-classify stored raw (regression check)")
    p.add_argument("--apply", action="store_true", help="write the result back")
    p = sub.add_parser("judge", help="judge one failed attempt as a scheduler would")
    p.add_argument("job")
    p.add_argument("run_key")
    p.add_argument("attempt", type=int)
    args = ap.parse_args(argv)
    jt = jobtypes.get(args.job_type)

    if args.cmd == "collect":
        try:
            print(json.dumps(jt.collect(args.app), ensure_ascii=False, indent=2))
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
    elif args.cmd == "judge":
        run = core.RunIdentity(args.job, args.run_key, args.attempt, job_type=args.job_type)
        print(json.dumps(dataclasses.asdict(core.judge(run)), ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
