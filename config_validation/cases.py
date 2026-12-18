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


def add(id, kind, params, start, knobs, expect, level, split="dev", pairs=()):
    CASES[id] = dict(id=id, family=id[0], kind=kind, params=[str(p) for p in params],
                     start=start, knobs=knobs, expect=expect, level=level, split=split,
                     pairs=list(pairs))


# H: one aggregation holding a few huge groups (4 keys): only executor memory helps
for i, (rows, split) in enumerate([(8_000_000, "dev"), (12_000_000, "dev"),
                                   (16_000_000, "dev"), (24_000_000, "heldout")], 1):
    add(f"H{i}", "group_list", ["--rows", rows, "--keys", 4, "--scan", 32],
        {EM: "512m", DM: "1g", SP: "8"}, {EM: MEM, SP: PARTS}, "heap", rows, split)

# P: 200 keys, 2 shuffle partitions: partitions or memory help
for i, (rows, split) in enumerate([(8_000_000, "dev"), (16_000_000, "dev"),
                                   (32_000_000, "heldout")], 1):
    add(f"P{i}", "group_list", ["--rows", rows, "--keys", 200, "--payload", 256, "--scan", 32],
        {EM: "1g", DM: "1g", SP: "2"}, {EM: MEM, SP: PARTS}, "skew_partition|heap", rows, split)

# S: a hot key holding `hot` of the rows (PerfGen-style skew), 200 partitions: partitions
# cannot split one key; memory can
for i, hot in enumerate([0.4, 0.55, 0.7], 1):
    add(f"S{i}", "group_list", ["--rows", 16_000_000, "--keys", 2000, "--hot", hot, "--scan", 32],
        {EM: "1g", DM: "1g", SP: "200"}, {EM: MEM, SP: PARTS}, "heap|skew_partition", hot,
        "heldout")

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
