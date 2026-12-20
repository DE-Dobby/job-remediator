# Roadmap

## Available in the checkout

- [x] [Delivery checks and missing row recovery](batch.md) with shared or separate storage
- [x] [Daily corrections](daily-close.md), [independent source checks](intake-witness.md)
      and [resumable publication](multi-sink.md)
- [x] [Recovery tests](recovery-testing.md) for interrupted batch jobs
- [x] [Review and approval](review.md) with a fresh check before dispatch

- [x] A kill switch (`remediator pause`) and global re-run, memory and trip budgets
      ([safety-limits.md](safety-limits.md))
- [x] At most one re-run per failed attempt, checked against Airflow's try number and
      claimed in the ledger, tested with separate processes ([rerun-guarantee.md](rerun-guarantee.md))
- [x] A Docker quick start, `remediator doctor` and `remediator report`
      ([quickstart.md](quickstart.md), [report.md](report.md))
- [x] Scheduler-independent core (collect → classify → rules → stop → history) with
      scheduler adapters and job types as plugins
- [x] Hang detection: a job past its `execution_timeout` is judged from the live job
      and stopped before any re-run
- [x] Re-run safety: declared outputs are checked before every re-run; a job declared
      unsafe is still re-run when the attempt had not reached its write, or when the
      built-in Iceberg `commit_check` finds no snapshot of the attempt in the catalog
- [x] Cluster policy: attach to Airflow tasks with no DAG changes (`observe` or `act`)
- [x] First version of the knowledge graph ([docs/ontology.md](ontology.md),
      section 8) as ledger tables: identity, one decision per failure with its outcome,
      incidents, and a model (Jev) scoring candidates in shadow mode
- [x] The graph layer on top of it (section 8.1): lineage written at judgment time, the
      six questions as code, an upstream failure or a shared outage changing a decision
      towards caution, an export and a synthetic demo
- [x] `remediator spark-submit`: settings adjusted and kept for a task that runs
      `spark-submit` itself
- [x] Airflow 3.3 and 3.4, both tested in CI
- [x] A small classifier trained on the ledger (`REMEDIATOR_MODEL=shadow`,
      `remediator model train`); it scores in shadow, and acts only through a policy
- [x] Notifications on escalation, a held re-run and an incident: log, Slack, signed
      webhook; deduplicated and recorded (`remediator notify test`)
- [x] Judge promotion path: `remediator policy show|set|check|history|rollback`, `suggest`
      as a one-way gate, `auto` only after a replay passes
- [x] A local language-model judge (Ollama), shadow only
- [x] Public evaluation (`remediator eval public`) on traces, logs and a report corpus,
      with a held-out slice per source
- [x] Exception to fix catalog in the graph, cross-checked by a second reader
- [x] New-error inbox, recorded resolutions, promotion with approval, redacted training export

## Open work

- [ ] Policy: Spark evidence for a Spark task it covers (find the job a foreign operator
      submitted), and choosing the job type per task
- [ ] Hangs: reproduce `hang_stuck_commit` and `timeout_unknown` on the cluster and set
      `REMEDIATOR_HANG_IDLE_S` and the rules from it; a deadline that does not end the
      task (an SLA or deadline alert); a lever for a stuck task (speculation) where the
      output allows it; a job left running by a worker that died
- [ ] Re-run safety: run the Iceberg `commit_check` against a REST catalog (Polaris) and
      through a whole judgment on the cluster
- [ ] Graph: collect outcomes and human labels on a real workload, set thresholds from
      them and open `suggest` mode for one error type (`remediator policy`); check the
      plan patterns against a live History Server. Later: `auto` mode on real outcomes
- [ ] Use history further: learn from fixes of similar jobs
- [ ] Hand failures no rule matches (`unknown`) to a model, suggest-only at first
- [ ] More scheduler adapters (Dagster, Argo, Prefect) and job types (Kubernetes pods,
      SQL engines, external sources)
- [ ] Streaming jobs (Spark Structured Streaming, Flink): detect lag before failure and
      restart from the checkpoint
