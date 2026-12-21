# Limitations

Limits of one feature are listed with it:
[re-run safety](rerun-safety.md#limits), [hangs](hangs.md#limits),
[Airflow task logs, the cluster policy and incidents](airflow.md#limits)
(and [what the policy does not do](airflow.md#what-it-does-not-do)),
[Jev](jev.md#how-well-it-scores), [Kubernetes access and cleanup](kubernetes.md#limits).
The rest is here.

## Python batch recovery

- [Batch](batch.md) checks one immutable delivery per job and date. It can
  detect transit loss only after the sender has sealed the source. Detecting
  earlier loss requires an [independent record](intake-witness.md). A row that is
  missing from the source database and also missing from the records it is compared
  with cannot be detected: both sides agree it never existed. This tool does not
  try to solve that. If a row can disappear before the first record is made, only a
  system that counted or logged it earlier can tell you.
- Each side needs durable local state for recovery. Separate stores require
  an authenticated request channel and an available sender. The included
  HTTP example runs on loopback.
- The caller owns the write lock and final business commit. A successful
  check cannot protect against a later change in the destination.
  [Multi-destination recovery](multi-sink.md) verifies each destination
  separately. Readers can see changes at different times.

## Scheduled retries

- Airflow is the supported scheduler. The [cluster policy](airflow.md#cluster-policy-no-dag-changes)
  reads task logs, and the [Spark wrapper](airflow.md#spark-submit-run-by-the-task-itself)
  can apply settings in client mode. The [Standalone example](small-team-setup.md)
  runs locally. YARN has no end-to-end validation.
- `RemediatedSparkJob` submits SparkApplications. Collecting Kubernetes
  evidence requires access to the [cluster](kubernetes.md#limits) and
  Spark History Server.
- Automated recovery covers batch jobs. Streaming jobs are outside its scope.
- Escalation records a decision and sends a [notification](notify.md) on
  configured channels. Delivery failures are not retried. Tests use local
  substitutes for Slack and webhook services. Optional [review forms](review.md)
  accept approvals and feedback. Plain message replies have no effect.

## What was verified

- Tested end to end on the cluster only with the twelve
  [reproduction jobs](reproduction-jobs.md). The other types
  [detected by name](failure-types.md#detected-by-name) were never produced on a
  cluster: the names are from source and documentation, the fixtures are hand-written,
  and the delays and retry caps are starting values, not measured ones.
- Two of the four hang types, `hang_stuck_commit` and `timeout_unknown`, were never
  produced on a cluster ([hangs](hangs.md#run-on-the-cluster)).

## Classification

- The error type of a failure detected by name is chosen from the exception the driver
  died with and its `Caused by` lines: the Java exception under py4j's wrapper,
  `Exception in thread "main"`, or the Python exception a traceback ends with when the
  log ends there. An exception logged earlier and recovered from (a commit Iceberg
  retried, a class probed and not found, a traceback a script caught) no longer labels
  the failure. Only when the log does not show what the driver died with (an executor
  lost, a driver killed from outside) is every exception in the log read,
  and such a recovered exception can still label it. Memory and exit-code signals are
  read before either. A failure stored under an older classifier version is read the
  same way when re-classified: the chain is rebuilt from its stored excerpt.
- The recorded `error_class` and `error_text` are that same exception where the log
  shows one; otherwise the first exception that is not a known consequence.
- The five plain-task types told apart by wording (`freshness_not_met`,
  `validation_failed`, `upstream_failure_reported`, `remote_command_failed`,
  `task_timeout`) come from a list of exception names and phrases, not from logs: a task
  that words its failure differently is `unknown`. A reporter of an upstream failure is
  recognised by what it says, not by its place in the DAG, and is linked to the failure
  it names by a key, not by a reference.

## Skew and memory

- `skew_partition` means the shuffle partitions are too big for a task, and the lever is
  more of them. `few_partitions` reproduces it: 200 even keys, 1.1GB of shuffle, two
  partitions, a 640m heap. On the cluster it failed, was given
  `spark.sql.shuffle.partitions=200` and completed on the second attempt, every time.
  The evidence is the shuffle bytes the earlier stages wrote divided by the failed
  stage's partitions (the tasks that die report nothing of their own), against a
  quarter of the heap one task has; the quarter is a starting value. What several
  unfinished stages are waiting for is not told apart.
- Raising `spark.sql.shuffle.partitions` only goes as far as adaptive execution lets it:
  small partitions are merged back up to 64MB of shuffle bytes (or to as few as the
  cluster has cores, when the whole shuffle is small). `few_partitions` uses data that
  does not compress so that 64MB of shuffle is about 64MB of rows; data that compresses
  well can be merged back into partitions that are again too big.
- A single hot key is not `skew_partition`: all its rows land in one task whatever the
  partition count. `skew_agg` is that case (its hot key is collected into one row): it
  failed 3 of 3 times with 200 partitions at 640m, completed 3 of 3 times with
  `executor.memory=1g`, and is classified `heap` whichever stage dies. There is no
  type or lever of its own for a hot key (adaptive skew-join splitting for joins,
  salting or a two-step aggregation for aggregates); more memory only works while the
  key's rows fit. The `skew_hot_key` mode (one partition 5x the others, rows not wider)
  takes the executor heap lever first and the partition count only after it, since
  more partitions cannot split one key (measured: config validation cases S1 - S8, see
  docs/config-validation.md). The shipped `skew_agg` fixture predates the byte measures
  and is still classified by task times.
- A driver OOMKill is told from exit 137 on the driver pod. The lever is
  `driver.memoryOverhead`; an unset one is taken as Spark's default. Seen on the cluster
  on a deliberately small driver; the rule's step is a starting value.
- The relative steps ([how a setting steps](how-it-works.md#how-a-setting-steps)) were
  run on the cluster through Airflow for the reproduction jobs only (`skew_agg` 640m to 1g,
  `driver_broadcast` 1g to 1536m and then refused at 2304m by the node-capacity check). Those runs were made with a heap step of 1.5; it is 2 now
  ([config validation](config-validation.md#rule-changes), rule 7), so the same jobs step to
  1280m and 2g. Their factors and caps are starting values, chosen so that the
  reproduction jobs get the values that fixed them; the 8g example is arithmetic, no job
  that size was run. A relative step only raises a setting; the
  settings that go down keep fixed steps.
- `max_factor` is counted from the value the job had when its setting was first changed.
  If the job's own configuration is raised later while an override is still kept, the
  cap is still counted from the old value.
- The node-capacity check asks whether a value could ever be scheduled: the container
  (executor, or driver for a `driver.*` setting) against the largest node's allocatable
  memory less `REMEDIATOR_NODE_HEADROOM_MB`. It does not look at what is free now, so a
  value that fits no node at the moment is submitted and waits Pending until other
  pods finish.

- A verified size range pools only failures with exactly the same signals. Real
  out-of-memory runs of one job differ (a skew or heap-message signal is there or not),
  which splits them into groups: in one local trial 44 labelled runs gave no range, and
  a range needs each group on its own to meet the minimum. A failure whose signals
  match no range gets the rule's next step.

## Re-runs and overrides

- Every re-run of any kind spends one of the attempts (`REMEDIATOR_MAX_TRIES`, default 3,
  which is also the Airflow task's `retries + 1`). A `retry_after` delay postpones an
  attempt; it does not add one.
- A verified setting is [re-tested one step lower](how-it-works.md#kept-settings) after
  5 completed runs or 30 days, and removed only once a run has completed on the job's
  original value. Both numbers are placeholders. On the cluster (through
  Airflow, with `REMEDIATOR_STEPDOWN_AFTER_RUNS=1`) `few_partitions`, `skew_agg` and
  `udf_pyspark_memory` each stepped back on the run after one completed with the kept
  value, failed the same way, were re-run with the kept value and completed; the
  override is held. A step back that completes was not seen: these jobs need their
  values.
  - An override that is still needed costs a failed attempt each time it is re-tested:
    one after the first 5 runs, then one per expiry. The failed attempt spends one of
    the run's attempts. Folding the value into the job and running
    `remediator overrides clear` ends that.
  - A job that may not be re-run (outputs declared unsafe, or undeclared, unless
    `REMEDIATOR_RERUN_UNKNOWN=allow`) is never re-tested: its overrides stay
    until someone clears them. So do overrides kept before migration 10, whose original
    value is not recorded; `remediator overrides list` shows them with original `-`.
  - A step back that fails for an unrelated reason (a throttled request, say) still
    counts as failed: the value is held until its next expiry.
  - The lower value is only shown to work by one completed run. If a later run fails
    with it, the rule steps up again from there, which need not give the earlier value
    exactly (1536m steps back to 1g, 1g steps up to 1536m; but a value rounded on the
    way up can come back one rounding unit off).
  - `clear` deletes the rows; that an override was cleared is not recorded.
- The `commit_conflict` delay is sized for the reproduction writers. A real writer's
  run time is not known to the rule; a loser re-run while the other writer is still
  committing loses again and spends an attempt. With three writers the last loser needs
  all three attempts.

## Incidents and outcomes

- Write-target grouping is for `commit_conflict` only, between jobs whose write targets
  were declared by hand or found by the graph's lineage ([below](#the-graph)). The 10-minute window, the confidence
  (1 − 1/members) and the 120s alternative delay are placeholders. The "alert" is a log
  line, and a Slack or webhook message when those channels are configured
  ([notify.md](notify.md)); who should receive it is the owner's decision.
- Outcomes: `cancelled` is never set (a cleared run is not detected), no job has an
  output check, and the 6h observation window is a placeholder. Airflow try numbers
  keep counting after a clear (`generation` stays 0): seen on the cluster, where the
  side judge's clear started try 2. That is not a hole for re-runs any more: a re-run is
  made only if the task instance is still failed on the try the decision was made for, and
  is claimed once in the ledger ([rerun-guarantee.md](rerun-guarantee.md)).

## The graph

The graph ([ontology.md](ontology.md), 8.1) was built and tested on fixtures, unit tests,
a real Postgres and one synthetic scenario. It has not run against a cluster, a live
History Server, an Iceberg catalog or Airflow Assets.

- The tables a job reads and writes are read from the History Server's plan text with
  patterns written from how Iceberg's scans and writes and Spark's file commands print
  (`graph/plan.py`). They were not checked against a live server of each Spark and Iceberg
  version. A plan that does not match gives no edge, which is "not known"; an edge that is
  wrong would group unrelated jobs or send a reader to the wrong upstream.
- Catalog, object store and node names come from the Spark conf and the pod list. A job
  that sets them elsewhere has no infrastructure edge. The grouping of an outage needs
  the same name on both sides (`catalog@host:port`): two addresses of one service are two
  resources.
- Q2 finds an upstream run by the scheduler's dependency (same run id) or by a data
  interval equal to the reader's, and knows a run only if the remediator saw it: a
  producer outside it has no state and is reported as `missing`, which is a wait, not a
  proof that it is late. A job with no data interval is not matched by dataset.
- Dependencies and Assets are recorded when a failure is judged, so a DAG's structure is
  known only for tasks that have failed at least once. In the asynchronous mode they ride
  in the queue row. Only Assets with a `uri` are read; aliases are skipped.
- An Iceberg snapshot is matched to a job by the Spark application id, which the ledger
  keeps for failed attempts only: a table written only by jobs that never failed has no
  writer from this source. OpenLineage jobs are matched by `<dag_id>.<task_id>` or by
  label; the namespace-to-kind mapping is small and fixed.
- The wait that replaces an immediate re-run (300s plus up to 60s), the 10-minute window of
  an infrastructure incident and the confidences are placeholders. Nothing measured them.
  The first failure of an outage is retried at once: there is no peer to see yet.
- The graph facts sent to Jev are a new prompt version (`v2-graph`) that was not tuned on
  any set: whether they improve its scores is unknown. The demo's scenario was written
  with its answers in mind and shows what the code does, not that it helps.
- The local language-model judge ([judges.md](judges.md)) is checked only against a fake
  server in the tests and by running the demo with small models on a laptop. Its
  probabilities come from the first answer token, or are self-reported when the server
  gives no log-probabilities; small models answer with a narrow spread of scores. No
  outcome-labelled data exists in the public fixtures, so its quality is unmeasured, and the
  demo's comparison with Jev is one made-up scenario of a few dozen candidates.
- Nothing expires `observed_at` edges, `failure_propagation` rows or the infrastructure
  nodes.

## Ledger

- Migration 05 stops writing `runs` (`attempt` replaces it) and no longer applies
  overrides stored before it: they are keyed by job name, which does not say which job.
- Nothing expires the stored Jev contexts, candidates, signals or raw evidence, or the
  features of the small classifier (`judgment.features`).
- The small classifier ([classifier.md](classifier.md#what-is-built)) has never been
  trained on a real ledger: no accuracy is known, and a type with fewer than 30 outcomes
  (10 runs, 3 jobs, both classes) gets none. Its score is read only when you set its
  policy to `suggest` or `auto` (`remediator policy`) and `REMEDIATOR_MODEL` allows it.
- The promotion path (`remediator policy`, [judges.md](judges.md#promoting-a-judge-shadow-suggest-auto))
  has run on synthetic ledger rows and a real Postgres in tests only; no real outcomes
  have promoted anything. `policy check` counts an allow as unsafe only when a person
  labelled it (`remediator label`), so on an unlabelled ledger "0 unsafe" means nobody
  said otherwise. It replays only re-runs that happened, so a judge's effect on failures
  the rules would have escalated is not measured, and thresholds tuned and checked on the
  same rows are optimistic.

## A common small-team setup

What [that setup](small-team-setup.md) does not give you:

- **A plain `spark-submit` is never adjusted without the wrapper or `remediator spark-args`.**
  The decision is made and recorded, the task is held and a person is told. A successful
  attempt of a plain task is not reported, so an override applied through `spark-args` is
  not marked verified afterwards.
- **Settings are read, not measured.** The command line, `spark-defaults.conf`, the master
  and the event log are what the job was *asked* to run with. A value set inside the
  application (`SparkSession.builder.config`) is seen only when the event log or History
  Server is readable, and a value taken from a shell variable is not known; the adjust rule
  then escalates (no current value to step from).
- **The master's application list is matched, not looked up.** By application id when the
  log has it, otherwise by name and start time. Two applications of one name started within
  seconds are not told apart.
- **Spark logs at `WARN` by default,** so lines such as "Finished task" are absent; the
  hung-or-slow verdict of a Spark task then rests on the event log. With none, it is
  `timeout_unknown`.
- **The new plain-task error types are `by_name`:** the 73 sample logs
  ([`tests/small_team/samples.py`](../tests/small_team/samples.py)) are written from the
  libraries' own messages, not read from a production system; a task that words its failure
  differently is `unknown` (and escalated). Five samples are kept as `unknown` on purpose.
- **A hung plain task is told from a slow one by its output only.** A task that is slow and
  silent looks hung; one that prints in a loop while stuck looks slow.
- **`retries=0`:** `AirflowFailException` and a sensor's timeout never reach the policy; a
  managed retry needs the side judge running and an Airflow account that may clear tasks.
- **Quick start:** a few failures (deadlock, `SlowDown`, expired catalog token, commit
  conflict, remote exit status, SSH key refusal) are raised by the sample task with the
  library's own message, not produced by a service.
