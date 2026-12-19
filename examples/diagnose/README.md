# Inspect a batch failure offline

From the checkout, after `pip install .`, try these synthetic logs. Each file
covers one attempt. Use `-` in either position to read standard input once.

| Command | First check |
| --- | --- |
| `remediator diagnose examples/diagnose/ingest.log` | Verify the rendered date, time zone and file name against the producer manifest. A missing path alone cannot tell a late delivery from a wrong date. |
| `echo 'cat: orders.csv: Permission denied' \| remediator diagnose -` | Check access as the user that runs the shell task. |
| `remediator diagnose examples/diagnose/transform.log` | Compare column names and aliases with the successful query and its schema. |
| `echo 'ERROR: invalid input syntax for type integer' \| remediator diagnose -` | Check changed field types and malformed values before changing a cast. |
| `remediator diagnose examples/diagnose/load.log` | Look up the batch in the destination. A dropped connection can hide a committed insert. |
| `echo 'HTTPError: 503 Server Error' \| remediator diagnose -` | Check service health and whether the request took effect. |

```sh
remediator diagnose examples/diagnose/failed.log --compare examples/diagnose/previous.log --json
```

The Spark command requested 1g of driver memory, down from 2g. Input rose
from 320 to 960 MiB. Only the failed log mentions a JVM memory error.
Check what the driver collected or broadcast. The differences do not prove
a cause. Supply the last comparable success yourself. The tool cannot verify
that it succeeded, that a requested setting took effect or that writes are safe.

For a Python collector, [compare a missing delivery with reviewed cases](../../docs/casebook.md#compare-a-missing-delivery-with-two-reviewed-cases).
With an existing local history, try
`python -m remediator.casebook advise --file cases.jsonl --job orders --log examples/diagnose/load.log`.
This supplies `connection_lost` and `load` and lists the missing context.
Verify transaction status and destination rows before supplying write state.

## Add a case

Create a text file with the minimum synthetic output that reproduces the
failure. Keep paths, identifiers and credentials out of shared examples.

```sh
printf 'stage=ingest\ninput_rows=0\nMissing partition\n' > my-case.log
remediator diagnose my-case.log
```

To contribute a regression test, add a `(line, expected_code)` pair to
`test_diagnosis` in `tests/test_diagnose.py`. The troubleshooting labels
are local to this command and grant no permission to retry.

Use UTF-8 text. The command returns 0 for a report (including `unknown`)
and 2 on input errors. For logs over 2 MiB, 20,000 lines or 8,192 characters
per line, extract one attempt with the command, measurements and exception
chain. Plain task classification reads the last 30 output lines. Marker
line numbers refer to the supplied text. Earlier warnings and handled
exceptions can match, so verify the order of events locally.

Measurements use whole `input_rows`, `input_bytes` or `input_size` with
a byte unit, Spark driver/executor memory with a suffix like `g`, and
`spark.sql.shuffle.partitions`. Missing values, differing units and multiple
distinct observations are left unranked. At most two distinct values per
field are shown. Reports omit raw lines but include counts and sizes.
