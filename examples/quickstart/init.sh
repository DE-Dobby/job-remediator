#!/bin/sh
# One-time setup, run by the `init` service: the ledger, the declared outputs, Airflow's own
# database. Safe to run again.
set -eu
remediator db-init --create-db
remediator declare-outputs /quickstart/job_outputs.yaml
# The rule for a refused connection waits 300 s before it re-runs. A quickstart should not
# take that long, so this database's copy of the rule waits 10 s. Nothing else is changed.
python - <<'PY'
import psycopg2
from remediator import dbinit
conn = psycopg2.connect(**dbinit.connection_params())
with conn, conn.cursor() as cur:
    cur.execute("UPDATE remediation_rules SET delay_s = 10, jitter_s = 0 "
                "WHERE error_code = 'service_unreachable' AND action = 'retry_after'")
    print(f"quickstart: the service_unreachable wait is 10 s ({cur.rowcount} rule updated)")
PY
airflow db migrate
