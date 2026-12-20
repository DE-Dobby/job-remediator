"""Static read-only inventories. No callback, module or query loading."""
import json
from dataclasses import asdict, replace
from pathlib import Path

from .bad_records import CSV, Column, Schema, inspect_csv
from .data_audit import Evidence, audit
from .incremental import Plan, collect
from .integrity import Batch, review


def configure(sub):
    parser = sub.add_parser("integrity", help="inspect a trusted local JSON inventory")
    parser.add_argument("operation", help="progress, inspect, compare or review")
    parser.add_argument("inventory")
    parser.add_argument("--json", action="store_true")


def _run(op, config):
    def file(item):
        return CSV(item["alias"], Path(item["path"]), item.get("delimiter", ","))

    if op in ("progress", "review"):
        data = config["plan"]
        plan = Plan(**dict(data, columns=tuple(map(tuple, data["columns"])),
                           key=tuple(data["key"])))
        db = Path(config["database"])
        if op == "progress":
            return replace(collect(db, plan), rows=())
    schema = Schema(tuple(Column(**c) for c in config["columns"]),
                    tuple(config["keys"]), config.get("unique", False))
    if op == "inspect":
        return inspect_csv(tuple(map(file, config["files"])), schema)
    reference, published = file(config["reference"]), file(config["published"])
    evidence = Evidence(**config["evidence"])
    if op == "compare":
        return audit(schema, reference, published, lambda: evidence, rule=config["rule"])
    if op == "review":
        return review(db, Batch(plan, schema, reference, published, lambda: evidence,
                                config["rule"], config.get("manifest")))
    raise ValueError


def _public(value):
    if isinstance(value, dict):
        return {k: _public(v) for k, v in value.items()
                if k not in ("rows", "evidence") and v is not None}
    if isinstance(value, tuple):
        return [_public(item) for item in value]
    return value


def _unique(pairs):
    value = dict(pairs)
    if len(value) != len(pairs):
        raise ValueError("duplicate field")
    return value


def run(args):
    try:
        config = json.loads(Path(args.inventory).read_text(encoding="utf-8"),
                            object_pairs_hook=_unique)
        result = _run(args.operation, config)
        data = _public(asdict(result))
    except Exception:
        data = {"status": "held", "reason": "check_inventory"}
    print(json.dumps(data, indent=None if args.json else 2))
    return 0 if data["status"] in ("valid", "match", "complete") else 1
