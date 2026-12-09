"""An aggregation over many keys with far too few shuffle partitions: fails with a JVM
heap OOM in the stage that reads the shuffle.

200 keys of about 6MB each (3,000 rows of 2KB), spread evenly: no key is hot. With
spark.sql.shuffle.partitions=2 each reducing task has to hold 100 groups at once, about
600MB, in a 640m heap. The groups are collected lists, which the aggregate keeps as
objects outside Spark's managed memory, so it cannot spill them.

Spread over more partitions the same data fits: a task then holds a few groups. That
is the lever (spark.sql.shuffle.partitions up); more executor memory is not needed.

The payload is 16 different SHA-512 digests in hex, so the shuffle's lz4 does not shrink
it: with adaptive execution on, small partitions are merged back up to 64MB of shuffle
bytes, and 64MB of this data is about 64MB of rows. A payload that compressed well
would be merged back into partitions too big to hold.

The rows are generated, not read: the scan side is many small tasks, so the failure can
only be in the stage after the shuffle.
"""
from __future__ import annotations

import sys

from pyspark.sql import functions as F

sys.path.insert(0, "/opt/jobs")
import _common  # noqa: E402

KEYS = 200
ROWS_PER_KEY = 3000
DIGESTS = 16                # x 128 hex characters = 2KB per row
SCAN_TASKS = 48


def main() -> int:
    spark = _common.session("few_partitions")
    rows = spark.range(0, KEYS * ROWS_PER_KEY, 1, SCAN_TASKS)
    payload = F.concat(*[F.sha2(F.concat(F.col("id").cast("string"), F.lit(f"/{i}")), 512)
                         for i in range(DIGESTS)])
    src = rows.select((F.col("id") % KEYS).alias("k"), payload.alias("payload"))

    out = (src.groupBy("k")
           .agg(F.count("*").alias("n"), F.collect_list("payload").alias("payloads"))
           .select("k", "n", F.size("payloads").alias("payload_count")))
    _common.run(out)
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
