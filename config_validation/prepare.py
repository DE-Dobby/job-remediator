"""Write the parquet tables the `bcast` and `D` cases read (once).

    python -m config_validation.prepare            # 600k to 1.8M rows of 512 characters
"""
from __future__ import annotations

from config_validation import cases as cs, sweep

ROWS = (600_000, 1_200_000, 1_500_000, 1_800_000)


def main() -> None:
    jobs = [(dict(kind="bcast", start={}, params=["--prepare", "--rows", str(r), "--payload",
                                                    "512", "--path", f"{cs.HDATA}{r}"]),
             {"executor.memory": "3g"}, f"prep_d{r}") for r in ROWS]
    print([r["rc"] for r in sweep.run_many(jobs)])


if __name__ == "__main__":
    main()
