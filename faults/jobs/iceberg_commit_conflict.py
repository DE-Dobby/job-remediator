"""One writer of an Iceberg table that several jobs write at the same time: the writer
that loses a commit fails with CommitFailedException.

Run as three jobs (commit_conflict_a, _b, _c in faults/jobs.yaml) that differ only in
WRITER. Each one overwrites the *same* partition of the same table again and again for
DURATION_S seconds. The table is created with commit.retry.num-retries=0, so a commit
whose base was replaced by another writer is not retried by Iceberg: the job fails.

A commit is a compare-and-swap of the table's metadata location in the JDBC catalog, so
exactly one of two overlapping commits wins. Each loss ends one writer; with three
writers running together two of them are expected to fail and the last one completes.
A writer running alone never conflicts and completes.

The catalog is Iceberg's JDBC catalog in the `ops` Postgres database (its two tables
are created on first use); data and metadata files go to MinIO through s3a. The
catalog's name, uri and warehouse come from the Spark conf in faults/jobs.yaml; only the
database user and password are added here, from the environment.

Re-run safety: the partition is replaced as a whole by rows that depend only on WRITER,
so a second run of the same writer leaves the same rows as the first.
"""
from __future__ import annotations

import os
import sys
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

CATALOG = "lake"
NAMESPACE = f"{CATALOG}.repro"
TABLE = f"{NAMESPACE}.orders"
DAY = "2026-01-01"                  # the one partition every writer replaces
ROWS = 1000


def session(writer: str) -> SparkSession:
    """Build the session with the catalog's database credentials from the environment."""
    spark = (SparkSession.builder.appName(f"commit_conflict_{writer}")
             .config(f"spark.sql.catalog.{CATALOG}.jdbc.user", os.environ["PG_USER"])
             .config(f"spark.sql.catalog.{CATALOG}.jdbc.password", os.environ["PG_PASSWORD"])
             .getOrCreate())
    print(f"JOB app=commit_conflict_{writer} spark={spark.version}", flush=True)
    return spark


def ensure_table(spark: SparkSession) -> None:
    """Create the namespace and the table if they are missing.

    Three writers start together, so two of them can try to create the same thing. That
    is a start-up race, not the conflict this job is for: it is tried again.
    """
    for attempt in range(5):
        try:
            spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {NAMESPACE}")
            spark.sql(f"""
                CREATE TABLE IF NOT EXISTS {TABLE} (id bigint, day date, writer string, amount double)
                USING iceberg PARTITIONED BY (day)
                TBLPROPERTIES ('commit.retry.num-retries' = '0')""")
            return
        except Exception as exc:  # noqa: BLE001
            if attempt == 4:
                raise
            print(f"JOB setup retry {attempt + 1}: {type(exc).__name__}", flush=True)
            time.sleep(2 + attempt)


def main() -> int:
    writer = os.environ.get("WRITER", "a")
    duration_s = int(os.environ.get("DURATION_S", "180"))
    spark = session(writer)
    ensure_table(spark)
    rows = (spark.range(ROWS)
            .select("id", F.lit(DAY).cast("date").alias("day"), F.lit(writer).alias("writer"),
                    (F.col("id") * 1.5).alias("amount")))
    deadline, rounds = time.time() + duration_s, 0
    while time.time() < deadline:
        # Replaces partition day=DAY. Loses to a concurrent writer with
        # org.apache.iceberg.exceptions.CommitFailedException, which ends the job.
        rows.writeTo(TABLE).overwritePartitions()
        rounds += 1
        print(f"JOB writer={writer} commit={rounds}", flush=True)
    print(f"JOB action=done commits={rounds}", flush=True)
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
