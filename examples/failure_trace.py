"""Run from the repository root with python3 -m examples.failure_trace."""
import json

from remediator.failure_trace import trace


def example():
    day = "2026-03-07"
    fetch = dict(job="python_fetch", partition=day)
    build = dict(job="sql_build", partition=day)
    export = dict(job="file_export", partition=day)
    steps = [dict(fetch, requires=[]), dict(build, requires=[fetch]),
             dict(export, requires=[build])]
    run = dict(version="v1", attempt=1)
    events = [
        dict(fetch, **run, at=10, state="failed", kind="local", code="HTTP_429"),
        dict(build, **run, at=12, state="failed", kind="input", code="MISSING_TABLE"),
        dict(export, **run, at=13, state="upstream_failed"),
    ]
    return trace(steps, events, version="v1", as_of=15)


if __name__ == "__main__":
    print(json.dumps(example(), indent=2))
