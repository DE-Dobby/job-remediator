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
