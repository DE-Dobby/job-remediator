"""Local storage reproduction. Requires migration 28 in an isolated test ledger."""

import os
import re
import sys

from psycopg2.extensions import parse_dsn

from remediator import atomic_batch, verification

ROWS = [{"order": 1, "units": 3}, {"order": 2, "units": 1}]


def deliver(key, version, request):
    options = parse_dsn(os.environ["REMEDIATOR_DB_DSN"])
    if not re.fullmatch(r"-c search_path=t_[a-f0-9]{12}", options.get("options", "")):
        raise ValueError("requires an isolated test schema")
    host = options.get("host", "")
    if not host.startswith("/") and host not in ("127.0.0.1", "::1", "localhost"):
        raise ValueError("requires local test database")
    proof = {
        "request": request,
        "contract": {
            "target": atomic_batch.TARGET,
            "business_key": key,
            "version": version,
            "expected": verification.digest(ROWS),
        },
    }
    try:
        print(atomic_batch.publish(proof, ROWS))
    except ValueError:
        print("conflict")


if __name__ == "__main__":
    deliver(*sys.argv[1:])
