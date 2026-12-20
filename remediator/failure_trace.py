"""Read-only incident grouping over partition-level reprocessing steps."""
from __future__ import annotations

import re
from collections import defaultdict
from datetime import datetime
from graphlib import CycleError, TopologicalSorter

Key = tuple[str, str, str]


def _key(row, default=None) -> Key:
    key = row["job"], row["partition"], row.get("version", default)
    if not all(isinstance(s, str) and s and s.strip() == s for s in key):
        raise ValueError("expected job, partition and version")
    part = key[1]
    if len(part) == 22:
        hour = datetime.fromisoformat(part)
        if hour.utcoffset() is None or hour.minute or hour.isoformat(timespec="minutes") != part:
            raise ValueError("invalid offset hour")
        return key
    pattern = {7: "%Y-%m", 10: "%Y-%m-%d", 13: "%Y-%m-%dT%H"}.get(len(part))
    if not pattern or not re.fullmatch(r"[0-9]{4}-[0-9]{2}(-[0-9]{2}(T[0-9]{2})?)?", part):
        raise ValueError("expected month, date or hour")
    datetime.strptime(part, pattern)
    return key


def _ref(key):
    return dict(zip(("job", "partition", "version"), key))


def _number(n):
    if type(n) is not int or n < 0:
        raise ValueError("expected non-negative integer time or attempt")
    return n


def _snapshot(events, as_of):
    """One terminal observation per attempt. Arrival order has no precedence."""
    attempts = defaultdict(lambda: defaultdict(set))
    for row in events:
        at = _number(row["at"])
        seen = _number(row.get("seen_at", at))
        if seen > as_of:
            continue
        if seen < at:
            raise ValueError("event received before occurrence")
        state = row["state"]
        kind = row.get("kind", "unknown")
        code = row.get("code", "")
        if state not in ("failed", "upstream_failed", "success", "skipped", "not_arrived"):
            raise ValueError("unsupported observation state")
        if kind not in ("local", "input", "unknown") or (kind != "unknown" and state != "failed"):
            raise ValueError("kind applies only to failed observations")
        if not isinstance(code, str) or not re.fullmatch(r"[A-Za-z0-9_.:-]{0,80}", code):
            raise ValueError("expected short diagnostic code")
        attempts[_key(row)][_number(row["attempt"])].add((at, state, kind, code))

    current = {}
    for key, runs in attempts.items():
        last = max(runs)
        if len(runs[last]) != 1:
            continue
        at, state, kind, code = next(iter(runs[last]))
        if any(t > at for i in runs if i != last for t, *_ in runs[i]):
            continue
        current[key] = dict(at=at, attempt=last, state=state, kind=kind, code=code)
    return current, attempts.keys()


def trace(steps: list[dict], observations: list[dict], *, version: str, as_of: int) -> dict:
    """Group active failure candidates. Never authorize retries or change state.

    Supply plan(...)["steps"] and a default input snapshot version. Every
    observation must carry an explicit version. See docs/failure_trace.md.
    """
    try:
        return _trace(steps, observations, version, _number(as_of))
    except (KeyError, ValueError, TypeError, AttributeError, OverflowError) as exc:
        return dict(status="unknown", reason=str(exc), groups=[], order=[], stops=[])


def _trace(steps, observations, version, as_of):
    if not isinstance(version, str) or not version.strip() or version.strip() != version:
        raise ValueError("expected default version")
    parents = {}
    incomplete = set()
    for step in steps:
        key = _key(step, version)
        refs = step.get("requires")
        if key in parents:
            raise ValueError(f"duplicate step at {key}")
        if not isinstance(refs, list):
            incomplete.add(key)
            refs = []
        inputs = sorted(_key(r, version) for r in refs)
        if len(set(inputs)) != len(inputs):
            raise ValueError(f"duplicate dependency at {key}")
        parents[key] = inputs
    current, observed = _snapshot(observations, as_of)
    graph = TopologicalSorter(dict(sorted(parents.items())))
    stops, groups, order = [], {}, []
    # Per node and root keep one witness plus every contributing edge.
    paths = defaultdict(dict)
    held = set()

    def stop(key, reason, inputs=()):
        held.add(key)
        stops.append(dict(work=_ref(key), reason=reason, evidence=current.get(key),
                          inputs=list(map(_ref, inputs)),
                          input_evidence=[current.get(p) for p in inputs]))

    for key in sorted(observed - set(parents) - {p for ps in parents.values() for p in ps}):
        if current.get(key, {}).get("state") != "success":
            stop(key, "outside_graph")

    try:
        graph.prepare()
    except CycleError as exc:
        stop(exc.args[1][0], "cycle", exc.args[1])

    visited = set()
    while graph.is_active():
        ready = sorted(graph.get_ready())
        for key in ready:
            visited.add(key)
            event = current.get(key)
            if not event:
                stop(key, "conflicting_attempts" if key in observed else "missing_observation")
                continue
            state = event["state"]
            if state == "success":
                continue
            if state in ("skipped", "not_arrived"):
                stop(key, state)
                continue
            if key in incomplete:
                stop(key, "missing_requires")
                continue
            if key not in parents:
                stop(key, "missing_step")
                continue

            inputs = parents[key]
            later = [p for p in inputs if p in current and current[p]["at"] > event["at"]]
            uncertain = [p for p in inputs if p in held]
            if later:
                stop(key, "newer_input_observation", later)
            if uncertain:
                stop(key, "unresolved_input", uncertain)
            blocked = [p for p in inputs if paths[p] and p not in later]
            if state == "upstream_failed" or event["kind"] == "input":
                if not blocked:
                    if key not in held:
                        stop(key, "no_observed_blocker", inputs)
                    continue
                for parent in blocked:
                    for root, path in paths[parent].items():
                        paths[key].setdefault(root, path + [key])
                        groups[root]["edges"].append([_ref(parent), _ref(key)])
                for root, path in paths[key].items():
                    groups[root]["affected"].append(dict(
                        work=_ref(key), evidence=event, path=list(map(_ref, path))))
                review = "verify_inputs_and_check_need"
            elif event["kind"] == "local" or (not blocked and key not in held):
                if blocked:
                    stop(key, "local_failure_with_blocked_inputs", blocked)
                paths[key][key] = [key]
                groups[key] = dict(root=_ref(key), evidence=event, affected=[], edges=[])
                review = "investigate_cause"
            else:
                if blocked:
                    stop(key, "ambiguous_failure", blocked)
                continue
            order.append(dict(work=_ref(key), review=review, held=key in held,
                              requires=list(map(_ref, inputs))))
        graph.done(*ready)

    for key in sorted(parents.keys() - visited - held):
        stop(key, "cycle_or_dependent", parents[key])
    return dict(status="partial" if stops else "complete", groups=list(groups.values()),
                order=order, stops=stops)
