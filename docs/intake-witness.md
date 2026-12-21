# Detect loss before intake

An order can disappear before the receipt ledger, producer database and
delivery all record it. Those three records then agree. To cover that case,
an independent sender closes a manifest before the first lossy step. Use
the same job, date, input version, code revision and generation throughout.
Close the final snapshot after applying cancellations, updates and deletions.

Run `python -m remediator.intake_witness_example` for a disposable SQLite
example. The sender seals two orders, only one reaches the receiver, and
a separate archive supplies the missing order.

```python
from remediator.recollection import View, recover

def load(scope):
    return View(
        receipts.close_for(scope),
        producer.close_for(scope),
        transport.read(scope),
        witness=sender.close_for(scope),
    )

report = recover(
    ledger, sinks, latest=current_head, load=load, mode="witness",
    supply=archive.supply, apply=True, policy=may_recover,
    authorize=may_publish, fenced=still_owner,
)
```

The caller provides three `source.Evidence` objects created with
`source.capture(scope, rows, closed=True, complete=True)` and a
`recollection.Shipment`. Authenticate each snapshot in the application.
Generate the witness independently of the receipt ledger and downstream
stores. Known limit: if every trusted source loses the same row, the library
cannot tell that snapshot from a legitimate smaller one, and the check passes.

* `report.witness_checks` compares the sender's close with the receipt.
  `report.audits` keeps the receipt-to-database, database-to-delivery and
  receipt-to-delivery checks. An unavailable close has no missing count.
* A missing, invalid, stale, duplicate or unclosed proof blocks publication.
  Only pure omissions can trigger a supply request. The archive returns the
  requested keys (or a full replacement with `full=True`) for the same cut.
  The combined typed values must match the sender's close. Inspect
  `report.verified` and require `report.complete` before using results.
  The library leaves the producer's copy unchanged.
* Applying witness mode pins that minimum level per job in the recovery
  journal, even on a failed verification. Revisit earlier dates under the
  stronger mode before declaring the job complete. An already bound generation
  with a conflicting close needs a newer generation and input version.
  Retain the journal and use the same upgraded writer protocol throughout.
* The default `intake` mode and explicit `producer` mode keep their original
  evidence requirements. Select `mode="witness"` explicitly to use the
  pre-intake close. Read-only runs never request archive rows or pin a mode.

See [scheduled recovery](recollection.md) for store layout, ownership, limits,
authorization and the remaining publication constraints.
