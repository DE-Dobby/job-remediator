"""Run raw configs in parallel lanes (one Standalone cluster each)."""
from __future__ import annotations

import queue
from concurrent.futures import ThreadPoolExecutor

from config_validation import cluster, harness as h

import os

LANES = tuple(int(x) for x in os.environ.get("CV_LANES", "0,1").split(","))   # cases that share a path or a store need one lane


def run_many(jobs: list[tuple[dict, dict, str]], lanes=LANES) -> list[dict]:
    """jobs: [(case, cfg, tag)] -> results in order."""
    free: queue.Queue = queue.Queue()
    for ln in lanes:
        free.put(ln)

    def one(j):
        case, cfg, tag = j
        ln = free.get()
        try:
            r = h.run_raw(case, cfg, tag, cluster.url(ln))
        finally:
            free.put(ln)
        return {"tag": tag, "cfg": cfg, **{k: r[k] for k in ("rc", "ok", "seconds", "core_h", "gb_h", "log")}}
    with ThreadPoolExecutor(len(lanes)) as ex:
        return list(ex.map(one, jobs))
