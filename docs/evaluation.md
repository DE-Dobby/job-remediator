# Evaluating the judgment on public data

`remediator eval public` judges failures that someone else recorded and scores the
judgment against what really happened. It runs offline, reads only a path you give it,
writes nothing and sends nothing (except the optional judge sample below). No dataset is
in this repository and none may be committed: fetch them yourself, keep them outside the
checkout, and check each licence first.

What it can and cannot say is the point, so each source states it.

| `--dataset` | Source | Licence | Labels it has | What it measures |
|---|---|---|---|---|
| `loghub-hadoop` | Loghub, Zenodo 8196385, `Hadoop.zip` | CC-BY-4.0 (Zenodo record); cite Zhu et al., ISSRE 2023 | injected fault per application: machine down, network disconnection, disk full | classification of failed task attempts against the injected fault; grouping of failures on one machine; re-run outcome of task attempts. Small: tens of failed attempts |
| `philly` | Microsoft Philly traces, `trace-data.tar.gz` (`cluster_job_log`) | CC-BY-4.0 | final job status; attempts with machine and time | whether a re-attempt of a failed job succeeded. No error text: the rules cannot classify anything, only counts and the small model can be compared |
| `google-2011` | Google cluster-data 2011, bucket `clusterdata-2011-2`, `task_events` parts | CC-BY-4.0 | event per task run: EVICT, FAIL, FINISH, KILL | whether the next run of an evicted or failed task finished. No error text; EVICT is the only scheduler word the rules can read (`pod_evicted`) |
| `catalog` | the projects' own source at pinned tags (below) | Apache-2.0 | none: a hand mapping | which exceptions each project defines, and which of them the classifier recognises |
| `corpus` | Stack Overflow API, Apache JIRA REST, GitHub issues (`remediator.public_eval.collect`) | per item: CC BY-SA (Stack Overflow), Apache-2.0 (JIRA), none stated (GitHub, local research use only) | none: the cause is read from the answer or resolution by rules | classification of real error text against the cause the answer gives. Labels are machine-made |

Not used: Alibaba cluster traces (download is behind a form), Google 2019 (BigQuery billing).

## Fetching

```sh
D=~/projects/job-remediator-data            # anywhere outside the checkout
mkdir -p $D/loghub-hadoop && cd $D/loghub-hadoop
curl -L -o Hadoop.zip https://zenodo.org/api/records/8196385/files/Hadoop.zip/content && unzip Hadoop.zip
# Philly: only cluster_job_log is needed (the archive is 1 GB)
mkdir -p $D/philly && cd $D/philly
curl -L -o trace-data.tar.gz https://github.com/msr-fiddle/philly-traces/raw/master/trace-data.tar.gz
tar xzf trace-data.tar.gz trace-data/cluster_job_log && rm trace-data.tar.gz
# Google 2011: any run of parts is enough (each is 1-2 MB); the loader reads task_events/*.csv.gz
mkdir -p $D/google-2011/task_events && cd $D/google-2011/task_events
for i in $(seq 100 139); do curl -O https://storage.googleapis.com/clusterdata-2011-2/task_events/part-00$i-of-00500.csv.gz; done
# corpus: polite collectors, one request at a time, no login
python -m remediator.public_eval.collect jira   --out $D/corpus
python -m remediator.public_eval.collect so     --out $D/corpus   # stops at the anonymous daily quota
python -m remediator.public_eval.collect github --out $D/corpus   # needs `gh` for its rate limit
# Loghub-2.0 (Zenodo 8275861): one zip per system; Hadoop 4 MB, ZooKeeper 1 MB, Spark 230 MB
mkdir -p $D/loghub2 && cd $D/loghub2
for f in Hadoop Zookeeper Spark; do curl -L -o $f.zip "https://zenodo.org/records/8275861/files/$f.zip?download=1" && unzip -oq $f.zip -d $f; done
# GHALogs (Zenodo 10154920): run metadata only (runs.json.gz is 1 GB, readable while partial;
# the 142 GB of logs are not used); the repository file gives each repository's language
mkdir -p $D/ghalogs && cd $D/ghalogs
curl -L -o runs.json.gz "https://zenodo.org/records/10154920/files/runs.json.gz?download=1"
curl -L -o repositories.json.gz "https://zenodo.org/records/10154920/files/repositories.json.gz?download=1"
# not fetched: the Public Jira Dataset (Zenodo 5901804) is `restricted` (an access request),
# Alibaba cluster-trace 2018 sits behind a form
# catalog: pinned versions
#   apache/spark v4.3.0  common/utils/src/main/resources/error/error-conditions.json   -> $D/projects/spark/
#   apache/iceberg apache-iceberg-1.10.0  api/src/main/java/org/apache/iceberg/exceptions/*.java -> $D/projects/iceberg/
#   apache/iceberg-python pyiceberg-0.12.0  pyiceberg/exceptions.py                    -> $D/projects/pyiceberg/pyiceberg/
#   apache/airflow 3.1.0  airflow-core/src/airflow/exceptions.py, task-sdk/src/airflow/sdk/exceptions.py
#                                           -> $D/projects/airflow/exceptions-3.1.0.py, sdk-exceptions-3.1.0.py
```

## Running

```sh
remediator eval public --dataset loghub-hadoop --path $D/loghub-hadoop            # --split dev (default)
remediator eval public --dataset philly        --path $D/philly
remediator eval public --dataset google-2011   --path $D/google-2011
remediator eval public --dataset catalog       --path $D/projects
remediator eval public --dataset corpus        --path $D/corpus
remediator eval public --dataset loghub2       --path $D/loghub2           # template -> unknown rate
remediator eval public --dataset ghalogs       --path $D/ghalogs           # did a re-run help
remediator eval public ... --split final      # the held-out slice: look once, after the rules are settled
remediator eval public ... --json             # the same, machine readable
remediator eval public --dataset google-2011 --path $D/google-2011 --judges 60 --llm-model llama3.1:8b
```

`--judges N` also scores a balanced sample of N decision points with Jev (only if
`JEV_API_KEY` is in the environment; one call per point; the state is the product's
allow-listed one, built by `shadow.build_context`) and with a local model through
Ollama. It is for a small sample on purpose; AUC on a balanced sample says whether a judge
ranks at all, not how well calibrated it is.

## How to read it

* **Splits are in time.** Re-run judgment: decision points are sorted by when the failed
  attempt ended; `dev` trains on the first 60% and scores the next 20%, `final` trains on
  the first 80% and scores the last 20%. Everything that learns (the counts, the logistic
  model, the choice between them as `remediator model train` makes it) sees only the
  earlier part, and its features at a point (track records of the machine, the submitter,
  the error type) are built from attempts that had already ended. Hadoop classification has
  nothing to train, so its applications are split within each fault label: the last 35% in
  time are `final`.
* **A decision point** is a failed attempt that has a later attempt in the same task or
  job. Its label is whether that next attempt succeeded. Failures with no next attempt, and
  next attempts that were killed on purpose, are left out and not counted as either answer:
  the trace does not say what a re-run would have done. Only runs that someone retried can
  be judged, which is a selection.
* **"Wrongly allowed"** is a re-run the policy chose and the trace shows failing; "same
  way" means it failed with the same classified error type (without error text: failed).
* **Policies** compared on the same rows: fixed retry (Airflow style: re-run while fewer
  than two earlier attempts), always escalate, the rules (with the product's own retry
  limits, `--uncapped` removes them), the counts baseline, the small model, and rules
  AND model (the model can only say no).
* **Mapping of labels to types** (Hadoop): machine down -> `executor_lost`,
  `network_transient` or `shuffle_fetch`; network disconnection -> `network_transient`;
  disk full -> `disk_space`. Attempts of applications labelled normal have no known cause
  and are excluded and counted. A lost node and a cut network, or a full disk, look the same
  from YARN's side, so some confusion between them is built in; the mapping was fixed
  before the rules were changed and not loosened afterwards.
* **Counts are small** for Hadoop and every number carries its n and a 95% Wilson interval.
* The rules answer here is the classifier plus the bundled seed rules (as `remediator
  demo`), not the whole system: no ledger, no declared outputs, no commit checks. Every
  attempt of a public trace is taken as safe to re-run. Re-run safety is not touched by
  anything here.

## The catalog and its mapping

`remediator/public_eval/catalog_map.csv` lists, per project, every identifier read from the
pinned sources with the type, re-run answer, provenance, confidence and reason that the
evaluation expects. Every row is `agent-judged`: written from the projects' documentation
and class hierarchies and the author's knowledge, not copied from a published mapping and
not prose from those projects. Where the author was unsure it chose the conservative
answer (`no` or `depends`, never `as_is` for anything that may already have written
output). It is meant to be cross-checked by someone else. `classifier_says` is what the
classifier answers for the synthetic line built from the identifier.

## The corpus labels

For Stack Overflow, JIRA and GitHub items the error text (code blocks with an exception
or error line) is classified; the cause text (accepted answer, resolution and comments,
issue explanation) is read by the keyword rules in `corpus.py` into a type and whether a
plain re-run would help. Both are machine reading; no person labelled anything. Spot check
of the rules: sample, read, count agreement (the numbers are in the evaluation report, not
here). Only identifiers and short keyword rules are in the repository; the collected text
and every item's URL, licence and author credit stay in the data directory.

## The catalog review, the exception graph and the components (second round)

- **Review.** `catalog_review.csv` holds a second reader's answers (32 unsafe mappings, 97
  disagreements, with a URL each). `catalog.apply_review()` applies them: an unsafe mapping
  is made conservative (and gets a regression test in `tests/test_catalog_review.py`), a
  disagreement is adopted only with a source and only when it does not loosen safety (11
  were rejected, with the reason in the file), an unreviewed low-confidence row becomes
  `needs-evidence` (escalate / depends). Provenance `codex-reviewed`; the evidence URL is a
  column of `catalog_map.csv` and is carried into the graph. A new metric,
  `rerun_allowed_where_the_answer_is_stop`, counts rows whose settled answer is no/depends
  while the classifier's type still allows a re-run (it was 20 of 2,298, it is 7).
- **Graph.** `remediator graph load-exceptions` turns every catalog row into an Exception
  node with candidate fixes, evidence URLs and corpus occurrence counts (docs/ontology.md,
  section 10); `remediator graph exception-coverage` is the per-project and version table.
- **Components.** `catalog_components.csv` (written by `components.py`) holds 408 pinned
  entries for the other components the stack runs on: S3 error codes, SeaweedFS (the codes
  of its own error table), Polaris, the Iceberg REST error model, iceberg-rust and OpenDAL,
  PostgreSQL SQLSTATEs with psycopg and SQLAlchemy, StarRocks over the MySQL protocol with
  PyMySQL, Keycloak's OIDC errors, boto3/botocore, requests/urllib3, paramiko, the AWS SDK
  v2, pyarrow filesystems, s3fs, S3A, Docker, Spark Standalone, the spark-operator
  application states, Kubernetes, NGINX, OAuth2 Proxy, FastAPI/Uvicorn, Prometheus,
  Grafana, Vector, Superset, Paimon and Lance. All `agent-judged` (or `needs-evidence`
  where the author was not sure): a plain re-run is allowed only where the request was
  refused before it ran (a throttle, a refused connection, an expired token); a broken
  connection, a timeout and every 5xx that may have run are `depends` and end with a person.
- **Rule changes** (all measured on dev, the classifier is the Spark job type and the
  Airflow task type): auth 401/403, S3A access denied, OOM-named Spark conditions and
  `INTERNAL_ERROR_*`, `FAILED_JDBC.CONNECTION`, Python `ConnectionError`/`TimeoutError`,
  the PyIceberg vocabulary, `node_lost`/`host_unreachable` (escalate) instead of treating a
  lost node as a retry, and an incident window per resource kind
  (`config.window_for`: node 30 min, catalog and object store 10 min).

## More sources, each with its own held-out

The split is by a stable hash of the source's own unit (application for Hadoop traces,
template for Loghub-2.0, repository for GHALogs; 35% held out), and `--split final` is
looked at once after the settings are fixed.

- **Loghub-2.0** (Hadoop, Spark, ZooKeeper; HDFS not fetched, 320 MB): the warning and
  error lines of real logs, each judged alone. No cause label exists, so it measures
  coverage, not accuracy: the share of those lines (and of their templates) the classifier
  gives a type other than `unknown`, and the most frequent unknown templates, which are
  the candidates for new patterns. A line judged alone is the hardest case for a
  classifier written to read whole logs, and most warnings are not failures.
- **GHALogs** (CI runs of public repositories): from run metadata only. A run keeps its last
  attempt and the number of attempts; the share of runs run again that ended in success,
  the share of runs never run again that did, and, for a first run that failed, the share
  whose next run on the same commit succeeded. A bar for "a re-run helps", not a test of the
  classifier; a CI failure is not a batch failure, and runs that were run again are
  selected (a person chose to).

### The second reader's pass over the component catalog

`components_review.csv` holds what a second reader decided about the 346 component entries
(41 unsafe, 32 disagreements, 55 it could not settle; 218 agreed). Unsafe entries are
conservative now (a regression test each in `tests/test_components_review.py`); a
disagreement is adopted unless its answer is looser than ours (3 were not: PostgreSQL unique
violation, its psycopg twin, and Docker exit 125, all kept at `no`); an entry nobody could
settle is `needs-evidence`: its only graph fix is an escalate, and its type is `unknown`
rather than one whose rule re-runs. The reader's source URL is the entry's evidence URL.
`catalog_unsure.csv` lists the 125 rows of the first catalog it could not settle; they are
`needs-evidence` too, replacing the earlier stand-in (the low-confidence `depends` rows).
`components.safety()` counts entries that say stop while their type's rule still re-runs.
Because a 503 from a REST catalog may follow a commit that landed, the Spark job type now
reads Iceberg's `ServiceUnavailableException` and `ServiceFailureException` as
`commit_state_unknown` (escalate), as PyIceberg's already were.

### Spark out-of-memory conditions

`AGGREGATE_OUT_OF_MEMORY`, `POINTER_ARRAY_OUT_OF_MEMORY` and
`CANNOT_LOAD_STATE_STORE.HDFS_STORE_PROVIDER_OUT_OF_MEMORY` were read as `heap` (raise
`executor.memory`, re-run) while the catalog says `depends`, because the name does not tell
JVM heap from native or container memory. The classifier now keeps `heap` for them only when
the log carries the JVM's own words (`Java heap space`, `GC overhead limit exceeded`); a
container kill (exit 137, `OOMKilled`) is read earlier as `jvm_overhead`; with none of
these the type is `unknown` (mode `oom_condition_unspecified`) and a person decides.
Regression tests: `tests/test_classify.py`. The catalog expects `unknown` / `depends` for
the three, and the metric `a re-run still allowed where the answer is no/depends` for the
Spark conditions counts 4 of 2,120.

### Entries the second reader listed as missing

`catalog_components.csv` has 62 more entries (review column `added-from-review`): PostgreSQL
`08007` and `40003` (and 08004, 08P01) with psycopg's `TransactionResolutionUnknown` and
`StatementCompletionUnknown`, SQLAlchemy `DisconnectionError` and `InvalidatePoolError`,
StarRocks 1203, 5024, 5074, 5077, 5203, 5204, 5300 and 5903 to 5905 (names from `ErrorCode.java`
at 4.1.8) with PyMySQL's client codes, Polaris 408, 409 `NamespaceNotEmptyException`, 400, 404
`FileIOUnknownHostException` and the 503 cases, S3 and S3A names, botocore, pyarrow, s3fs,
requests, urllib3 and paramiko exceptions, Spark Standalone, spark-operator, Kubernetes and
Docker states, Lance (`CommitStatusUnknownError`, `CommitConflict`, `RetryableCommitConflict`),
Paimon, OpenDAL, Keycloak's offline and client session errors and NGINX `limit_req`. The
evidence URL of each is the one the reader gave (the source at the pinned version, or the
documentation; Lance, Paimon, OpenDAL, s3fs, urllib3 and paramiko have no pinned tag there and
point at the default branch). The answers are conservative: all `no` or `depends`, an escalating
type, and nothing here raises the number of entries whose type still re-runs.

### Where the data comes from

Nothing in the table above is in the repository. The commands under "Fetching" fetch each
source; the catalog sources go under `$D/projects/` (the files named there, and SeaweedFS'
`weed/s3api/s3err/s3api_errors.go` at tag 4.54 as `$D/projects/seaweedfs/s3api_errors.go`).
The other entries cite public pages (the `evidence_url` column) and need no download.
Regenerate the two catalog files
with `python -m remediator.public_eval.catalog $D/projects > remediator/public_eval/catalog_map.csv`
and `python -m remediator.public_eval.components $D/projects/seaweedfs/s3api_errors.go >
remediator/public_eval/catalog_components.csv`.
