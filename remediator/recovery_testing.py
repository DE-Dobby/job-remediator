"""Offline fault injection for explicitly supplied, trusted synthetic batches."""
from __future__ import annotations

import json
import math
import multiprocessing
import os
import tempfile
import time
from collections import Counter
from collections.abc import Callable
from dataclasses import asdict, dataclass, field
from datetime import date
from pathlib import Path


@dataclass(frozen=True)
class Scope:
    job: str
    partition: str
    input_version: str
    revision: str

    def __post_init__(self):
        if not all(isinstance(v, str) and v.strip() for v in vars(self).values()):
            raise ValueError("Scope fields must be nonblank strings")
        if date.fromisoformat(self.partition).isoformat() != self.partition:
            raise ValueError("Expected YYYY-MM-DD")


@dataclass(frozen=True)
class Snapshot:
    """Complete consumer rows (key, canonical value including version) and publications."""
    rows: tuple[tuple[str, str], ...]
    writes: int | None = None

    def __post_init__(self):
        if not isinstance(self.rows, tuple) or any(
            not isinstance(row, tuple) or len(row) != 2
            or not all(isinstance(v, str) for v in row) or not row[0]
            for row in self.rows
        ):
            raise ValueError("Expected a tuple of string pairs with nonempty keys")
        if self.writes is not None and (type(self.writes) is not int or self.writes < 0):
            raise ValueError("Invalid publication count")

    @property
    def duplicates(self):
        return len(self.rows) - len({k for k, _ in self.rows})


@dataclass(frozen=True)
class Adapter:
    scope: Scope
    inputs: tuple
    initialize: Callable[[Path, Scope], None]
    run: Callable[[Path, Scope, tuple, Callable[[str], None]], object]
    read: Callable[[Path, Scope], Snapshot]
    expected: Snapshot
    invariant: Callable[[Snapshot], bool] | None = None
    after_commit: Snapshot | None = None


@dataclass
class Case:
    name: str
    errors: list[str] = field(default_factory=list)
    interrupted: Snapshot | None = None
    actual: Snapshot | None = None
    skipped: str | None = None


@dataclass
class Report:
    scope: Scope
    expected: Snapshot
    cases: list[Case] = field(default_factory=list)

    @property
    def passed(self):
        return bool(self.cases) and not any(c.errors for c in self.cases)

    def as_dict(self):
        return dict(asdict(self), passed=self.passed, writes_observable=self.expected.writes is not None)

    def diagnostics(self):
        return "\n".join(f"{c.name}: {e}" for c in self.cases for e in c.errors)

    def assert_passed(self):
        if not self.passed:
            raise AssertionError(self.diagnostics())


_CRASH = 73
_POINTS = ("collecting", "before_commit", "after_commit", "lost_response")


def _child(adapter, root, phase, output, barrier):
    os.chdir(root)
    scope = adapter.scope

    def crash(point):
        output.write_text(json.dumps({"reached": point}))
        os._exit(_CRASH)  # No unwinding, finally blocks or graceful shutdown.

    def observer(point):
        if point in _POINTS[:3] and point == phase:
            crash(point)

    try:
        data = {}
        if phase == "initialize":
            (root / "scope.json").write_text(json.dumps(asdict(scope)))
            adapter.initialize(root, scope)
        elif phase in ("read", "verify"):
            snapshot = adapter.read(root, scope)
            if not isinstance(snapshot, Snapshot):
                raise ValueError("unknown consumer state")
            data = asdict(snapshot)
            if phase == "verify" and adapter.invariant is not None:
                data["valid"] = adapter.invariant(snapshot) is True
        else:
            if barrier is not None:
                barrier.wait()
            rows = adapter.inputs[:-1] if phase == "missing_row" else adapter.inputs
            adapter.run(root, scope, rows, observer)
            if phase == "lost_response":
                crash(phase)
        output.write_text(json.dumps(data))
    except Exception as exc:  # noqa: BLE001 - report adapter failures
        output.write_text(json.dumps({"error": f"{type(exc).__name__}: {exc}"}))


def _phase(adapter, root, phase, timeout):
    ctx = multiprocessing.get_context("spawn")
    barrier = ctx.Barrier(2) if phase == "concurrent" else None
    children = []
    deadline = time.monotonic() + timeout
    try:
        for index in range(2 if barrier else 1):
            output = root.parent / f"{index}.json"
            output.unlink(missing_ok=True)
            child = ctx.Process(target=_child, args=(adapter, root, phase, output, barrier))
            child.start()
            children.append((child, output))
        for child, output in children:
            child.join(max(0, deadline - time.monotonic()))
            if child.exitcode is None:
                raise TimeoutError(f"timeout after {timeout}s")
            if not output.exists():
                raise RuntimeError(f"no evidence from child (exit {child.exitcode})")
            data = json.loads(output.read_text())
            if "error" in data:
                raise RuntimeError(data["error"])
            if phase in _POINTS:
                if data.get("reached") != phase or child.exitcode != _CRASH:
                    raise RuntimeError("fault point not reached")
            elif child.exitcode != 0:
                raise RuntimeError(f"unexpected exit {child.exitcode}")
            if phase in ("read", "verify"):
                state = Snapshot(tuple(map(tuple, data["rows"])), data["writes"])
                return (state, data.get("valid", True)) if phase == "verify" else state
    except Exception as exc:
        raise RuntimeError(f"{phase}: {exc}") from exc
    finally:
        for child, _ in children:
            if child.is_alive():
                child.kill()
            child.join()
            child.close()


def _compare(actual, expected):
    errors = []
    seen, wanted = Counter(actual.rows), Counter(expected.rows)
    if seen != wanted:
        errors.append(f"missing={sum((wanted-seen).values())}, "
                      f"unexpected={sum((seen-wanted).values())}, "
                      f"duplicate keys={actual.duplicates}")
    if actual.writes != expected.writes:
        errors.append(f"writes={actual.writes}, expected={expected.writes}")
    return errors


def check_recovery(adapter: Adapter, *, timeout: float = 10) -> Report:
    """Run all scenarios. Timeout is per child phase, in seconds."""
    if not isinstance(adapter, Adapter) or not isinstance(adapter.scope, Scope):
        raise TypeError("An explicit test Adapter and Scope are required")
    if not math.isfinite(timeout) or timeout <= 0:
        raise ValueError("Expected a finite positive timeout")
    expected = adapter.expected
    if not isinstance(expected, Snapshot) or (not expected.rows and not expected.writes) or expected.duplicates:
        raise ValueError("Independent unique rows or evidence of empty publication required")
    if expected.writes == 0:
        raise ValueError("Expected a positive publication count or None")
    if not isinstance(adapter.inputs, tuple):
        raise TypeError("Provide a tuple of synthetic input rows")
    report = Report(adapter.scope, expected)
    for name in ("normal", "repeat", *_POINTS, "concurrent", "missing_row"):
        case = Case(name)
        report.cases.append(case)
        if name == "missing_row" and not adapter.inputs:
            case.skipped = "empty input has no row to omit"
            continue
        with tempfile.TemporaryDirectory(prefix="recovery-") as directory:
            root = Path(directory).resolve() / "target"
            root.mkdir()

            def invoke(phase, root=root):
                return _phase(adapter, root, phase, timeout)

            try:
                invoke("initialize")
                empty = Snapshot((), 0 if expected.writes is not None else None)
                if invoke("read") != empty:
                    raise ValueError("target must start empty with matching write telemetry")
                invoke(name)
                if name not in ("normal", "concurrent"):
                    case.interrupted = invoke("read")
                    before = name in ("collecting", "before_commit", "missing_row")
                    intermediate = empty if before else expected
                    if name == "after_commit" and adapter.after_commit is not None:
                        intermediate = adapter.after_commit
                    problems = _compare(case.interrupted, intermediate)
                    case.errors.extend("before retry: " + p for p in problems)
                    invoke("restart")
                case.actual, valid = invoke("verify")
                if not valid:
                    case.errors.append("consumer invariant failed")
                case.errors.extend(_compare(case.actual, expected))
                baseline = report.cases[0].actual
                if name != "normal":
                    if baseline is None or report.cases[0].errors:
                        case.errors.append("no valid normal baseline")
                    elif _compare(case.actual, baseline):
                        case.errors.append("different from normal run")
            except Exception as exc:  # noqa: BLE001 - report adapter failures
                case.errors.append(str(exc))
    return report
