"""Parameterised pandas UDF memory, for the config-change validation (config_validation/).

ROWS rows of PAYLOAD bytes go through mapInPandas. Each Python task keeps HOLD_MB of its
own memory alive (state that no setting makes smaller) and works on Arrow batches whose
size is set by spark.sql.execution.arrow.maxRecordsPerBatch / maxBytesPerBatch. So the
Python process needs about HOLD_MB + a batch: the first part only more memory fixes, the
second a smaller batch fixes too. Generated in the job; no input data.
"""
from __future__ import annotations

import os
import sys

import pandas as pd
from pyspark.sql import functions as F
from pyspark.sql.types import LongType, StructField, StructType

sys.path.insert(0, "/opt/jobs")
import _common  # noqa: E402

ROWS = int(os.environ.get("ROWS", "400000"))
PAYLOAD = int(os.environ.get("PAYLOAD", "2000"))
HOLD_MB = int(os.environ.get("HOLD_MB", "0"))
OUT = StructType([StructField("id", LongType()), StructField("n", LongType())])


def work(batches):
    keep = bytearray(HOLD_MB * 1024 * 1024)
    for i in range(0, len(keep), 4096):
        keep[i] = 1                                    # touch the pages
    for pdf in batches:
        n = pdf["p"].str.len()
        print(f"PYBATCH rows={len(pdf)} hold={len(keep)}", flush=True)
        yield pd.DataFrame({"id": pdf["id"].astype("int64"), "n": n.astype("int64")})


def main() -> int:
    spark = _common.session("cv_udf_hold")
    src = spark.range(0, ROWS, 1, 4).select("id", F.repeat(F.lit("x"), PAYLOAD).alias("p"))
    _common.run(src.mapInPandas(work, schema=OUT))
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
