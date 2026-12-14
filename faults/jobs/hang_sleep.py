"""Never finishes: every task of its one stage sleeps for a day. Run only with a
deadline (`timeout_s` in faults/jobs.yaml), as hang_no_executors and hang_stuck_stage."""
from __future__ import annotations

import sys
import time

sys.path.insert(0, "/opt/jobs")
import _common  # noqa: E402


def main() -> int:
    spark = _common.session("hang_sleep")
    # Two tasks that neither fail nor end. With no executor they are never started.
    spark.sparkContext.parallelize(range(4), 2).foreach(lambda _: time.sleep(86400))
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
