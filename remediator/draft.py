"""Read local Spark SQL event JSON lines or physical plan text without retaining SQL."""
import json
import re

from remediator.graph.plan import plan_tables

MODES = {"AppendData": "append", "OverwritePartitionsDynamic": "overwrite_partition",
         "MergeRows": "merge"}
NODE = re.compile(r"\b(AppendData|OverwritePartitionsDynamic|MergeRows|OverwriteByExpression|"
                  r"ReplaceData|WriteDelta|IcebergWrite|InsertIntoHadoopFsRelationCommand)\b")


def _plan(event):
    for field in ("physicalPlanDescription", "planDescription"):
        text = event.get(field)
        if isinstance(text, str) and text:
            return text
    nodes = [event.get("sparkPlanInfo")]
    lines = []
    while nodes:
        node = nodes.pop()
        if isinstance(node, dict):
            lines.append(f"{node.get('nodeName', '')} {node.get('simpleString', '')}")
            children = node.get("children")
            if isinstance(children, list):
                nodes.extend(children)
    return "\n".join(lines)


def draft(lines, scheduler, workflow, task):
    targets = {}
    unresolved = []
    for n, line in enumerate(lines, 1):
        if line.lstrip().startswith("{"):
            try:
                event = json.loads(line)
            except ValueError:
                unresolved.append(n)
                continue
            line = _plan(event)
        for part in line.splitlines():
            nodes = NODE.findall(part)
            try:
                writes = plan_tables(part)["writes"]
            except ValueError:
                unresolved.append(n)
                continue
            if nodes and not writes:
                unresolved.append(n)
            for target in writes:
                modes = {MODES.get(node, "unknown") for node in nodes if node != "IcebergWrite"}
                if nodes == ["InsertIntoHadoopFsRelationCommand"]:
                    args = {arg.strip() for arg in part.split(",")[1:]}
                    if "Append" in args and "Overwrite" not in args:
                        modes = {"append"}
                mode = next(iter(modes)) if len(modes) == 1 and len(writes) == 1 else "unknown"
                targets.setdefault(target, []).append(
                    {"line": n, "nodes": nodes, "inferred_mode": mode})
    outputs = []
    for (kind, identifier), evidence in targets.items():
        modes = {e["inferred_mode"] for e in evidence}
        outputs.append({"kind": kind, "identifier": identifier,
                        "write_mode": modes.pop() if len(modes) == 1 else "unknown",
                        "rerun_safe": "unknown", "evidence": evidence})
    return {"review_required": True,
            "warning": "Partial evidence only. Verify targets, modes and all external writes.",
            "unresolved_lines": sorted(set(unresolved)),
            "jobs": [{"scheduler": scheduler, "workflow_id": workflow, "task_id": task,
                      "external_writes": "unknown", "outputs": outputs}]}
