#!/bin/sh
# One-time setup, run by the `init` service: the ledger, the declared outputs, the storage
# bucket, Airflow's own database and the Spark pool. Safe to run again.
set -eu
remediator db-init --create-db
remediator declare-outputs /qs/job_outputs.yaml
# The seeded rules wait 2 to 5 minutes before a re-run. A demo should not take that long, so
# this database's copy of every wait longer than 10 s is 10 s. Nothing else is changed.
python - <<'PY'
import psycopg2
from remediator import dbinit
conn = psycopg2.connect(**dbinit.connection_params())
with conn, conn.cursor() as cur:
    cur.execute("UPDATE remediation_rules SET delay_s = 10, jitter_s = 0 "
                "WHERE action = 'retry_after' AND delay_s > 10")
    print(f"quickstart: every retry_after wait is now 10 s ({cur.rowcount} rules updated)")
PY
# The warehouse the Iceberg catalog writes to, on the S3-compatible store.
python - <<'PY'
import boto3
s3 = boto3.client("s3", endpoint_url="http://s3:8333")
for name in ("warehouse",):
    try:
        s3.create_bucket(Bucket=name)
    except Exception as e:                      # already there
        print(f"quickstart: bucket {name}: {e}")
print("quickstart: buckets", [b["Name"] for b in s3.list_buckets()["Buckets"]])
PY
airflow db migrate
airflow pools set spark 1 "one Spark application at a time on the small cluster"
