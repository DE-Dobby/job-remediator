"""`remediator graph ...`: ask the graph, export it, load lineage, run the demo.

    remediator graph ask q1 --failure 42        one of the six questions about a failure
    remediator graph ask all --failure 42 --json
    remediator graph export --format mermaid    the graph as Mermaid text
    remediator graph export --format html --out graph.html
    remediator graph ingest-openlineage events.json
    remediator graph ingest-iceberg lake.sales.orders
    remediator graph demo                       a synthetic scenario, needs a scratch Postgres

Every question is asked as of a time (--as-of, default now): the failure's past only, and
what had been recorded by then.
"""
from __future__ import annotations

import argparse
import datetime
import json
import pathlib
import sys

import psycopg2

from remediator import config, iceberg_check, ledger
from remediator.graph import context, demo, export, lineage

QUESTIONS = ("q1", "q2", "q3", "q4", "q5", "q6", "all")


def add_parser(sub) -> None:
    """Register the `graph` command and its subcommands on an argparse subparsers object."""
    p = sub.add_parser("graph", help="the knowledge graph over the ledger: ask the six "
                                     "questions, export, load lineage, run the demo")
    g = p.add_subparsers(dest="graph_cmd", required=True)
    a = g.add_parser("ask", help="answer one of Q1-Q6 about a stored failure")
    a.add_argument("question", choices=QUESTIONS)
    a.add_argument("--failure", type=int, required=True, help="a failure_id")
    a.add_argument("--as-of", help="ISO time the answer is as of (default: now)")
    a.add_argument("--json", action="store_true", help="print the answer as JSON")
    e = g.add_parser("export", help="print the graph as Mermaid or one HTML page")
    e.add_argument("--format", choices=["mermaid", "html"], default="mermaid")
    e.add_argument("--detail", choices=["summary", "full"], default="summary")
    e.add_argument("--failure", type=int, help="only what is near this failure")
    e.add_argument("--depth", type=int, default=2, help="edges from the failure (default 2)")
    e.add_argument("--out", type=pathlib.Path, help="write to this file instead of stdout")
    o = g.add_parser("ingest-openlineage", help="load OpenLineage run events (a JSON file) "
                                                "as reads and writes")
    o.add_argument("file", type=pathlib.Path)
    o.add_argument("--scheduler", help="match jobs of this scheduler instance only")
    i = g.add_parser("ingest-iceberg", help="read a table's snapshots from its catalog "
                                            "(PyIceberg, the `iceberg` extra) and record "
                                            "which failed job wrote them")
    i.add_argument("table", help="catalog.namespace.table")
    d = g.add_parser("demo", help="a synthetic scenario judged by the real code in a scratch "
                                  "schema of a Postgres; JEV_API_KEY adds live Jev scores")
    d.add_argument("--dsn", help="libpq connection string or URL of a Postgres in which a "
                                 "schema may be created (default: REMEDIATOR_DB_DSN, then "
                                 "the REMEDIATOR_DB_* settings)")
    d.add_argument("--out-dir", type=pathlib.Path, help="write graph.mmd, graph.html and "
                                                         "answers.json here")
    d.add_argument("--no-jev", action="store_true", help="do not call Jev even with a key set")
    d.add_argument("--keep", action="store_true", help="keep the scratch schema afterwards")
    d.add_argument("--compare", action="store_true",
                   help="with a Jev key, score every state a second time without the graph "
                        "facts (doubles the calls)")
    d.add_argument("--llm-model", action="append", default=[], metavar="TAG",
                   help="also score every state with this local model (Ollama tag, e.g. "
                        "llama3.1:8b); repeat for several")
    d.add_argument("--llm-url", help="its server (default REMEDIATOR_LLM_URL, "
                                     "http://127.0.0.1:11434)")
    d.add_argument("--llm-score", choices=("logprob", "selfreport"), default="logprob",
                   help="the probability from the answer's token probabilities (default) or "
                        "a number the model writes")
    d.add_argument("--verbose", action="store_true", help="print every judging log line")


def _when(text: str | None, conn):
    if not text:
        return ledger.now(conn)
    t = datetime.datetime.fromisoformat(text.replace("Z", "+00:00"))
    return t if t.tzinfo else t.replace(tzinfo=datetime.timezone.utc)


def run(args, out=print) -> int:
    """Run one `graph` subcommand. Returns the exit code."""
    try:
        return _run(args, out)
    except (psycopg2.Error, RuntimeError, OSError, ValueError) as exc:
        raise SystemExit(f"graph {args.graph_cmd}: {str(exc).strip()}")


def _run(args, out) -> int:
    if args.graph_cmd == "demo":
        demo.run(args.dsn, args.out_dir, use_jev=not args.no_jev, keep=args.keep, out=out,
                 quiet=not args.verbose, compare=args.compare, llm_models=tuple(args.llm_model),
                 llm_url=args.llm_url, llm_score=args.llm_score)
        return 0
    conn = ledger.connect()
    try:
        if args.graph_cmd == "ask":
            with conn.cursor() as cur:
                cur.execute("SELECT error_code FROM failures WHERE failure_id = %s",
                            (args.failure,))
                row = cur.fetchone()
            conn.commit()
            if not row:
                raise ValueError(f"no failure {args.failure}")
            got = context.ask(conn, args.failure, _when(args.as_of, conn))
            names = [q for q in QUESTIONS[:-1] if args.question in (q, "all")]
            if args.json:
                out(json.dumps({q: got[q] for q in names}, indent=1, default=str))
            else:
                for q in names:
                    out(f"{q.upper()}  {context.describe(q, got, row[0] or '')}")
        elif args.graph_cmd == "export":
            graph = export.collect(conn, args.detail, args.failure, args.depth)
            text = (export.to_mermaid(graph) if args.format == "mermaid"
                    else export.to_html(graph))
            if args.out:
                args.out.write_text(text, encoding="utf-8")
                out(f"{args.out}: {len(graph['nodes'])} nodes, {len(graph['edges'])} edges")
            else:
                sys.stdout.write(text)
        elif args.graph_cmd == "ingest-openlineage":
            events = lineage.load_openlineage(args.file.read_text(encoding="utf-8"))
            out(str(lineage.ingest_openlineage(conn, events, scheduler=args.scheduler)))
        elif args.graph_cmd == "ingest-iceberg":
            snapshots, why = iceberg_check.snapshots_of(args.table)
            if snapshots is None:
                raise RuntimeError(why)
            out(str(lineage.record_snapshot_writers(conn, args.table, snapshots)))
    finally:
        conn.close()
    return 0
