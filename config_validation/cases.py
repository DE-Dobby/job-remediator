"""The workloads at several levels. Each case: a kind, parameters, an under-provisioned
start config, and the knobs the oracle searches (each with a value grid).

split: "dev" cases are what the rules are tuned on. "heldout" are frozen: their oracle and
their remediator runs are not looked at until the rules are fixed (docs/config-validation.md).
Held out: the whole skew family (S) and the whole driver-collect family (C), and the
largest level of heap (H4), partitions (P3) and broadcast (B3)."""
from __future__ import annotations

import os
from pathlib import Path

MEM = ["512m", "768m", "1g", "1536m", "2g", "3g", "4g", "6g"]
PARTS = ["2", "4", "8", "16", "32", "64", "200", "800"]
EM, DM, SP = "executor.memory", "driver.memory", "conf.spark.sql.shuffle.partitions"
BT = "conf.spark.sql.autoBroadcastJoinThreshold"
RS = "conf.spark.driver.maxResultSize"

CASES: dict[str, dict] = {}
HDATA = str(Path(os.environ.get("CV_DATA", Path.home() / "job-remediator-data" / "config-validation")) / "bcast" / "d")   # --prepare writes them


_LEGACY = {"C": 3, "S": 3}      # cases whose oracle was made before grids were trimmed


def add(id, kind, params, start, knobs, expect, level, split="dev", pairs=()):
    CASES[id] = dict(id=id, family=id[0], kind=kind, params=[str(p) for p in params],
                     start=start, knobs=knobs, expect=expect, level=level, split=split,
                     pairs=list(pairs), trim=id[0] in "RNCSEGFQ" and int(id[1:]) > _LEGACY.get(id[0], 0))


# H: one aggregation holding a few huge groups (4 keys): only executor memory helps
for i, (rows, split) in enumerate([(8_000_000, "dev"), (12_000_000, "dev"),
                                   (16_000_000, "dev"), (24_000_000, "heldout")], 1):
    add(f"H{i}", "group_list", ["--rows", rows, "--keys", 4, "--scan", 32],
        {EM: "512m", DM: "1g", SP: "8"}, {EM: MEM, SP: PARTS}, "heap", rows, split)

# H5: another dev level between H3 and the held-out H4, for the step-size experiment
add("H5", "group_list", ["--rows", 20_000_000, "--keys", 4, "--scan", 32],
    {EM: "512m", DM: "1g", SP: "8"}, {EM: MEM, SP: PARTS}, "heap", 20_000_000, "dev")

# H6, H7: dev levels beside the held-out H4 (24M), made once the three-attempt limit showed on
# H4 with the 1.5 step: they decide the step size on development cases
for i, rows in ((6, 22_000_000), (7, 28_000_000)):
    add(f"H{i}", "group_list", ["--rows", rows, "--keys", 4, "--scan", 32],
        {EM: "512m", DM: "1g", SP: "8"}, {EM: MEM, SP: PARTS}, "heap", rows, "dev")

# P: 200 keys, 2 shuffle partitions: partitions or memory help
for i, (rows, split) in enumerate([(8_000_000, "dev"), (16_000_000, "dev"),
                                   (32_000_000, "heldout")], 1):
    add(f"P{i}", "group_list", ["--rows", rows, "--keys", 200, "--payload", 256, "--scan", 32],
        {EM: "1g", DM: "1g", SP: "2"}, {EM: MEM, SP: PARTS}, "skew_partition|heap", rows, split)

# S: a hot key holding `hot` of the rows (PerfGen-style skew), 200 partitions: partitions
# cannot split one key; memory can
# S1, S2 moved to dev and S3 stays held out (it was run once before the rework, so it is a
# seen case); S4-S6 are fresh held-out cases made before the skew rule was changed: other
# row counts, start heaps and partition counts.
for i, (hot, split) in enumerate([(0.4, "dev"), (0.55, "dev"), (0.7, "heldout")], 1):
    add(f"S{i}", "group_list", ["--rows", 16_000_000, "--keys", 2000, "--hot", hot, "--scan", 32],
        {EM: "1g", DM: "1g", SP: "200"}, {EM: MEM, SP: PARTS}, "heap|skew_partition", hot,
        split)
for i, (rows, hot, em, sp) in enumerate([(20_000_000, 0.5, "1g", "200"),
                                         (12_000_000, 0.62, "768m", "64"),
                                         (12_000_000, 0.8, "768m", "400")], 4):
    add(f"S{i}", "group_list", ["--rows", rows, "--keys", 2000, "--hot", hot, "--scan", 32],
        {EM: em, DM: "1g", SP: sp}, {EM: MEM, SP: PARTS}, "heap|skew_partition", hot, "heldout")

# S7, S8: dev cases with a hotter key, to see the first failure read as hot-key skew
for i, (rows, hot, em, sp) in enumerate([(12_000_000, 0.65, "1g", "200"),
                                         (20_000_000, 0.72, "1536m", "100")], 7):
    add(f"S{i}", "group_list", ["--rows", rows, "--keys", 2000, "--hot", hot, "--scan", 32],
        {EM: em, DM: "1g", SP: sp}, {EM: MEM, SP: PARTS}, "heap|skew_partition", hot, "dev")

# B: the dimension side is broadcast because the job raised the threshold: driver memory
# or the threshold fix it
for i, (rows, split) in enumerate([(600_000, "dev"), (1_200_000, "dev"),
                                   (1_800_000, "heldout")], 1):
    add(f"B{i}", "bcast", ["--rows", rows, "--payload", 512, "--path", f"{HDATA}{rows}"],
        {EM: "2g", DM: "1536m", BT: "3000000000"},
        {DM: MEM + ["8g"], BT: ["3000000000", "100000000", "10485760", "-1"]}, "driver", rows,
        split)

# C: collect() to the driver: driver memory, and maxResultSize for the big ones
for i, (rows, pay) in enumerate([(3_000_000, 64), (4_000_000, 256), (8_000_000, 256)], 1):
    add(f"C{i}", "collect", ["--rows", rows, "--payload", pay],
        {EM: "2g", DM: "512m"}, {DM: MEM + ["8g"], RS: ["1g", "2g", "4g", "0"]}, "driver",
        rows * pay, "heldout", pairs=[(DM, RS)])

# D: the same table, broadcast by a hint (`broadcast(dim)`): the threshold is no lever, only
# driver memory is
for i, (rows, start, split) in enumerate([(600_000, "1g", "dev"), (1_200_000, "1536m", "dev"),
                                          (1_500_000, "2g", "heldout")], 1):
    add(f"D{i}", "bcast", ["--rows", rows, "--payload", 512, "--path", f"{HDATA}{rows}",
                           "--hint", 1],
        {EM: "2g", DM: start}, {DM: MEM + ["8g"]}, "driver", rows, split)


# R: collect() of a result bigger than spark.driver.maxResultSize (1g by default), with a driver
# heap that can hold it: the limit is the failure, not the heap. R3 needs both the limit and a
# bigger heap. R is dev; C4 and C5 are fresh held-out cases of the same two shapes (other sizes).
for i, (rows, pay, drv, split) in enumerate([(5_000_000, 256, "6g", "dev"),
                                             (6_000_000, 256, "8g", "dev"),
                                             (5_000_000, 256, "3g", "dev")], 1):
    add(f"R{i}", "collect", ["--rows", rows, "--payload", pay],
        {EM: "2g", DM: drv}, {DM: MEM + ["8g"], RS: ["1g", "2g", "4g", "0"]}, "driver",
        rows * pay, split, pairs=[(DM, RS)])
for i, (rows, pay, drv) in enumerate([(5_500_000, 256, "6g"), (6_000_000, 192, "4g"),
                                      (5_500_000, 256, "3g")], 4):
    add(f"C{i}", "collect", ["--rows", rows, "--payload", pay],
        {EM: "2g", DM: drv}, {DM: MEM + ["8g"], RS: ["1g", "2g", "4g", "0"]}, "driver",
        rows * pay, "heldout", pairs=[(DM, RS)])

# N: a small driver heap (256m - 512m) and a result the heap cannot take: the driver log shows
# `IllegalStateException: unread block data` (docs/config-validation.md). Dedicated cases to
# see whether more driver heap is what fixes it.
SMALL = ["256m", "384m"] + MEM + ["8g"]
# N1, N2 start under Spark's minimum driver heap (it says so and does not start); N3 - N7 start
# at 512m with results of 0.3 - 1 GB, N6 and N7 held out
for i, (rows, pay, drv, split) in enumerate([(1_000_000, 64, "256m", "dev"),
                                             (2_000_000, 64, "384m", "dev"),
                                             (2_500_000, 128, "512m", "dev"),
                                             (5_000_000, 128, "512m", "dev"),
                                             (8_000_000, 64, "512m", "dev"),
                                             (6_000_000, 96, "512m", "heldout"),
                                             (4_000_000, 192, "512m", "heldout")], 1):
    add(f"N{i}", "collect", ["--rows", rows, "--payload", pay],
        {EM: "2g", DM: drv}, {DM: SMALL}, "driver", rows * pay, split)


# Faults that are made, not found: a job of sleeping tasks and a fault injected into one
# executor of its own application (workload.py, kind chaos). Executors are paused (SIGSTOP)
# for `hold` seconds; the driver declares them lost when no heartbeat arrives within
# spark.network.timeout. Spark's own retries are off for it (task.maxFailures=1), so one
# lost executor fails the job the way an executor lost repeatedly does.
NT = "conf.spark.network.timeout"
NT_GRID = ["20s", "30s", "60s", "120s", "300s", "600s"]
_CHAOS_CONF = {"conf.spark.task.maxFailures": "1", "conf.spark.executor.heartbeatInterval": "5s",
               "conf.spark.network.timeoutInterval": "5s"}
for i, (hold, start, split) in enumerate([(40, "20s", "dev"), (90, "30s", "dev"),
                                          (60, "20s", "heldout"), (150, "60s", "heldout")], 1):
    add(f"E{i}", "chaos", ["--mode", "pause", "--hold", hold, "--tasks", 8, "--task_s", 10],
        {EM: "1g", DM: "1g", NT: start, **_CHAOS_CONF}, {NT: NT_GRID}, "executor_lost", hold,
        split)


# K: S3A over a slow endpoint (s3.py): a write of 2 files, each uploaded as parallel parts, with
# a small connection pool. The reader or writer that cannot get a connection within
# `connection.acquisition.timeout` fails with "Timeout waiting for connection from pool".
from config_validation import s3 as _s3          # noqa: E402

CM = "conf.spark.hadoop.fs.s3a.connection.maximum"
CA = "conf.spark.hadoop.fs.s3a.connection.acquisition.timeout"
for i, (rows, pool, acq, split) in enumerate([(200_000, "1", "2s", "dev"),
                                              (300_000, "2", "2s", "dev"),
                                              (250_000, "1", "3s", "heldout"),
                                              (400_000, "2", "3s", "heldout")], 1):
    add(f"K{i}", "writefiles", ["--path", f"s3a://cvdata/out{i}", "--rows", rows,
                                "--payload", 512, "--scan", 2],
        {EM: "1g", DM: "1g", "conf.spark.task.maxFailures": "1",
         **_s3.s3a_conf(_s3.SLOW, **{"connection.maximum": pool, "connection.acquisition.timeout": acq,
                                     "attempts.maximum": "1", "retry.limit": "1",
                                     "multipart.size": "5M", "multipart.threshold": "5M",
                                     "fast.upload.active.blocks": "8", "threads.max": "8"})},
        {CM: ["1", "2", "4", "8", "500"], CA: ["2s", "10s", "60s"]},
        "s3_throttle", rows, split)
    CASES[f"K{i}"]["lane"] = 0           # one writer at a time: the cases share a store


# G: a shuffle bigger than the executors' local disk (a 400 MB volume, disk.py; lane 3). The rule
# for disk_space raises the shuffle partition count; the other levers a job has are the heap
# (fewer spills) and a better shuffle codec.
CODEC = "conf.spark.io.compression.codec"
for i, (rows, split) in enumerate([(1_800_000, "dev"), (2_200_000, "dev"),
                                   (2_000_000, "heldout"), (2_800_000, "heldout")], 1):
    add(f"G{i}", "spill", ["--rows", rows, "--payload", 256, "--keys", 1_000_000, "--scan", 16],
        {EM: "1g", DM: "1g", SP: "200", CODEC: "lz4"},
        {SP: PARTS, EM: MEM, CODEC: ["lz4", "zstd"]}, "disk_space", rows, split)
    CASES[f"G{i}"]["small_disk"] = True
    CASES[f"G{i}"]["lane"] = 3
