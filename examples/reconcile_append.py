"""Read one historical attempt using the worker's ledger and catalog configuration."""

import argparse
import json

from remediator.verification import reconcile

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("attempt_id", type=int)
    print(json.dumps(reconcile(parser.parse_args().attempt_id), sort_keys=True))
