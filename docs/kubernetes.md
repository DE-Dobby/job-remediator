# Kubernetes access

With `REMEDIATOR_SPARK_COLLECTOR=kubernetes` (the default) a failed Spark job is read
from the cluster it ran on. Everything asked of the cluster goes through
[`remediator/kube.py`](../remediator/kube.py): the official Kubernetes Python client
behind eight calls, each with a timeout. No `kubectl` is run.

```sh
pip install ".[kubernetes]"      # the airflow extra's Kubernetes provider installs it too
```

## Reaching the cluster

| Setting | Default | Meaning |
|---|---|---|
| `REMEDIATOR_KUBE_AUTH` | `auto` | `kubeconfig`, `in_cluster` (the service account of the pod it runs in), or `auto`: the kubeconfig when a file is there, otherwise `in_cluster` |
| `REMEDIATOR_KUBE_CONFIG` | empty | path of the kubeconfig; empty is the client's default (`$KUBECONFIG`, then `~/.kube/config`) |
| `REMEDIATOR_KUBE_CONTEXT` | `k3d-spark-ar` | context of that file; empty is its current one |
| `REMEDIATOR_KUBE_CLUSTER` | the context, or `default` | the cluster's name in the ledger. A unit is (cluster, namespace, uid), so set it where there is no context (`in_cluster`) and keep it when a context is renamed |
| `REMEDIATOR_KUBE_TIMEOUT_S` | `10` | seconds one request may take. A request is retried once on a connection error |
| `REMEDIATOR_NAMESPACE` | `spark` | the namespace jobs run in, or several, comma separated |
| `REMEDIATOR_KUBE_NAME_FALLBACK` | `on` | see [Finding an attempt](#finding-an-attempt) |

A judgment runs inside the failed task, so a cluster that does not answer costs at most
the timeout per request. What happens then depends on who asked:

- **A judgment does not guess.** If the attempt's SparkApplication cannot be looked
  for, or its record, its pods or its driver log cannot be read (no answer in time, a
  refused request, no client), `judge` raises `SourceUnavailable`: no failure is
  stored and no decision is made, because "no answer" is neither "no such job" nor "no
  executor was killed". The Airflow adapter logs it and, by default, fails the task (held);
  with `REMEDIATOR_RERUN_UNKNOWN=allow` it falls back to Airflow's own retry settings
  (`retries`, `retry_delay`). The one exception is a task
  that ran past its `execution_timeout`: its job may still be running and nobody could
  look, so it is failed instead of re-run next to it. A driver pod that is gone or
  never started is an answer (an empty log), not an error; so is a History Server that
  is down (the attempt's write then counts as unknown, see
  [re-run safety](rerun-safety.md)).
- **Stopping a job does not guess** either: it raises when the job could not be looked
  for or deleted, so no re-run starts next to it. `cleanup` deletes nothing when it
  cannot list.
- **Everything else reads "not there"** and logs the reason as a warning: the safety net
  that picks up an earlier attempt nobody judged, recording a finished attempt,
  `classify --all`, and the node size (one that cannot be read blocks no setting).

### Several namespaces

Every namespace in `REMEDIATOR_NAMESPACE` is searched for an attempt, so a job needs no
setting of its own: it is found where its DAG submitted it. A unit in the first
namespace is named by its SparkApplication's name, one in another namespace by
`<namespace>/<name>`; `remediator collect` and `classify` take either form, and a bare
name is looked for in each namespace in order. The namespace is part of the unit's
identity in the ledger. `dags/spark_jobs.py` submits to the first one.

## Finding an attempt

`RemediatedSparkJob` adds three labels to the manifest the DAG rendered, on the
SparkApplication and on its driver and executor pods (labels the manifest sets itself
are kept):

| Label | Value |
|---|---|
| `remediator/job` | the job name |
| `remediator/run` | 16 hex characters: a hash of scheduler, workflow, task, run id, map index and generation. A run id itself is not a valid label value |
| `remediator/attempt` | the try number |

An attempt is found with the selector `remediator/run=…,remediator/attempt=…`: one
request per namespace that returns that attempt's objects only, whatever else the
namespace holds. If none carries the labels (it was submitted before they existed, or by
a submitter that does not set them), the SparkApplications *without* a `remediator/run`
label are listed and matched by the attempt's name prefix, as before.
`REMEDIATOR_KUBE_NAME_FALLBACK=off` turns that second request off once every job is
submitted with labels. A submitter of your own gets the labels from
`jobtypes.get("spark").label_manifest(manifest_yaml, run)`.

Pods are selected by the spark-operator's own label (`sparkoperator.k8s.io/app-name`),
which works whoever submitted the job.

## Cleanup

Jobs are submitted so that what a failed attempt leaves stays on the cluster
(`delete_on_termination=False`, `spark.kubernetes.executor.deleteOnTermination=false`):
it is the evidence a judgment reads. Nothing removed it afterwards. Now:

```sh
remediator cleanup --dry-run -v       # what would go, and why each other unit is kept
remediator cleanup                    # make cleanup [DRY=1] [DAYS=7]
```

A SparkApplication is deleted, with its driver and executor pods, when all of this holds:

1. **It has ended**: its state is `COMPLETED`, `FAILED` or `SUBMISSION_FAILED`. One that
   runs, is being submitted, is on its way to an end (`FAILING`, `SUCCEEDING`) or has no
   state yet is never touched.
2. **The ledger is done with it.** A failed one has its failure stored *and* a decision
   made on it; a completed one is the unit of an attempt recorded as completed. Units
   are matched by cluster, namespace and uid, not by name. A unit the ledger does not
   know (someone else's job, or an attempt not judged yet) is kept.
3. **It ended at least `REMEDIATOR_UNIT_RETENTION_DAYS` ago** (default 7;
   `--retention-days`).

Just before the delete the object is read again: it must still be the same object (the
delete carries its uid as a precondition), still be in a final state, and have no pod
that is running or waiting. Its pods are deleted by name too, so none stays where
garbage collection does not reach it.

| Option | |
|---|---|
| `--dry-run` | delete nothing, print what would be deleted |
| `--retention-days N` | instead of the setting |
| `--only PATTERN` | only units whose name matches the shell pattern (`'orders-daily-*'`) |
| `--classified` | also delete failed units whose failure is stored but never got a decision: those stored by `remediator classify`, and those the safety net picked up for an attempt whose worker died. Neither is ever decided on, so without this they stay |
| `-v` | print each kept unit with the reason |

The command exits 1 if a delete was refused; the other units are still gone through.
Once a unit is deleted its failure can still be re-classified
from the ledger (`reclassify`), and judging the attempt again returns the stored
decision; the driver log beyond the stored excerpt and the pods are gone.

### Scheduling it

Nothing runs `cleanup` for you: it is a command, and a judgment never deletes anything.
Run it wherever the ledger and the cluster are both reachable, with the same settings
(`REMEDIATOR_DB_*`, `REMEDIATOR_KUBE_*`, `REMEDIATOR_NAMESPACE`) the judging side has;
once a day is plenty for a retention counted in days. Try `--dry-run -v` by hand first.

With cron:

```cron
# 04:30 every day; the environment file holds the REMEDIATOR_* settings
30 4 * * *  . /etc/job-remediator/env && /opt/remediator/bin/remediator cleanup >> /var/log/remediator-cleanup.log 2>&1
```

Or as a maintenance DAG, where the Airflow workers already reach both:

```python
import datetime

from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator

with DAG("remediator_cleanup", schedule="30 4 * * *", catchup=False,
         start_date=datetime.datetime(2026, 1, 1), tags=["maintenance", "remediator:off"]):
    BashOperator(task_id="cleanup", bash_command="remediator cleanup",
                 retries=0, execution_timeout=datetime.timedelta(minutes=30))
```

The task fails (exit 1) when a delete was refused, which is what should page someone.
The tag `remediator:off` keeps the [cluster policy](airflow.md#cluster-policy-no-dag-changes)
from judging the cleanup task itself. The defaults are deliberate and stay as they are
unless you pass the option: only units with a decision in the ledger go (`--classified`
is opt-in), and only after `REMEDIATOR_UNIT_RETENTION_DAYS` (7).

## RBAC

[`infra/rbac/remediator.yaml`](../infra/rbac/remediator.yaml) is everything the package
asks for: a ServiceAccount, a Role and RoleBinding for one namespace (apply them again
for each further namespace), and an optional ClusterRole for the nodes.

| Resource | Verbs | Used for |
|---|---|---|
| `sparkapplications` (`sparkoperator.k8s.io`) | `get`, `list` | finding an attempt, collecting its evidence, `classify --all`, `cleanup` |
| | `delete` | stopping a job that hung ([hangs](hangs.md)); `cleanup` |
| `pods` | `list` | exit codes and reasons of driver and executors; waiting for a stopped job's pods to go |
| | `delete` | `cleanup` only |
| `pods/log` | `get` | the driver log |
| `pods/proxy` | `get` | the REST API of a driver that is still running, for a job that timed out. Without it the History Server is asked |
| `nodes` (cluster-wide) | `list` | the largest node's size, so that a memory value no node could hold is not tried. Without it that check is skipped |

A deployment that only judges and never runs `cleanup` can drop `delete` on `pods`; one
that has no `execution_timeout` on any job can drop `pods/proxy`. Submitting jobs is not
in the file: the scheduler's operator does that with its own credentials. The local
stack does not apply the file; it uses the k3d admin kubeconfig.

## Run on the cluster

On k3d (k3s 1.34.12, spark-operator 2.5.2, Spark 4.1.4, `kubernetes` client 36.0.3),
on 2026-12-14. The first three checks ran while the stack's Postgres, MinIO and History
Server were down, so their ledger was a separate Postgres and their jobs were Spark's own
examples; the last ran on the rebuilt stack with its own ledger.

- **Same evidence.** `collect()` of the previous version (`kubectl`) and of this one
  returned identical dicts for all 26 SparkApplications on the cluster (16 failed, 10
  completed; three pods each), in 3.3 s against 0.6 s. `failed_units()` and the name
  fallback of `find()` agreed for all 26, which carry no labels.
- **A run end to end**, with a script in the adapter's place (`overrides_for`, a labelled
  submit, `record_attempt`, `judge`): a job that failed was found by its labels, judged
  and its decision stored; one that completed was recorded; one whose driver never
  started was judged with `signal="timeout"` and stopped, the SparkApplication and its
  pod gone 2 s later. The labels were on the driver and the executor pods.
- **With the published role only** (a token of the `remediator` ServiceAccount): a
  running job was read through `pods/proxy` and stopped, the nodes were listed, and
  `cleanup --dry-run` then `cleanup` with a retention of 0 deleted the two ended units of
  that run and their three pods and kept the other 26 ("not in the ledger"); a second
  run deleted nothing. `get secrets`, `create sparkapplications`, `delete configmaps`
  and `get pods` were refused.

- **A reproduction job on the stack**, same script: `udf_oom_killed` failed twice
  (`python_mem`, `arrow.maxBytesPerBatch` 1g to 256m to 64m) and completed on the third
  attempt, each attempt found by its labels. `cleanup --dry-run` kept all three at the
  default retention and listed all three with 21 pods at a retention of 0; a real run
  narrowed with `--only '*-t1-*'` deleted the first attempt and its 9 pods.

## Limits

- `in_cluster` was not run in a pod; which loader is called is covered by unit tests
  only. Jobs in a second namespace were not run on the cluster either (the local
  operator watches one), only against the fake in `tests/kubefake.py`.
- `REMEDIATOR_NAMESPACE` lists namespaces; there is no "all namespaces".
- The fallback by name prefix still lists every unlabelled SparkApplication of a
  namespace. It ends when the last unlabelled one is cleaned up, or with the setting.
- `cleanup` removes SparkApplications and their pods. Pods whose SparkApplication is
  already gone, event logs and History Server data are not its business.
- An attempt that could not be judged because the cluster did not answer is not judged
  later either: nothing is stored for it, and Airflow's retry runs without a decision.
  If the job then fails again, that attempt's safety net stores and classifies the
  earlier failure (no decision is made on it; `cleanup --classified` removes its unit).
- After a failure that is not a timeout, the adapter takes the job as ended when the
  cluster cannot be asked, and lets Airflow retry. An operator that lost its connection
  to the API server while the job kept running is not told apart from a job that failed.
- `faults/submit.py` and the Makefile still use `kubectl`; they are the local stack's
  tooling, not the package.
