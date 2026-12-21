# Quick start: five minutes, Docker only

You will run Airflow 3 and the remediator on your machine, break two tasks on purpose, and
watch the remediator **record** what it would do (observe), then **do** it (act), with a
person told through the log. Nothing here needs Spark or Kubernetes.

Needs Docker with Compose v2 and about 3 GB of free memory. Everything binds to `127.0.0.1`,
has no login and uses throwaway passwords: it is a demo, not a deployment.

```sh
git clone https://github.com/DE-Dobby/job-remediator && cd job-remediator/examples/quickstart
```

## What is in it

`docker-compose.yml` starts four containers (all with memory and CPU limits):

| Service | What |
|---|---|
| `postgres` | one Postgres: Airflow's metadata database and the remediator's **ledger** (`ops`) |
| `init` | runs once: creates the ledger and applies every migration (`remediator db-init`), loads the declared outputs, migrates Airflow's database |
| `airflow` | Airflow 3.3 (api server, scheduler, DAG processor in one container) with the remediator installed and its [cluster policy](airflow.md#cluster-policy-no-dag-changes) on |
| `remediator` | the command line, run with `docker compose run --rm remediator <command>` |

And two sample DAGs ([`dags/quickstart.py`](../examples/quickstart/dags/quickstart.py)), which
mention the remediator nowhere. Each fails on its first try the way a task does when the service
it calls is down (`ConnectionRefusedError`), and works on the next:

| DAG | What the task does | Declared in [`job_outputs.yaml`](../examples/quickstart/job_outputs.yaml) | What the remediator should do |
|---|---|---|---|
| `quickstart_flaky_report` | rewrites a report file | `rerun_safe: "yes"`: running it twice leaves one report | re-run it after a short wait |
| `quickstart_charge_customer` | **appends** a line to a charges log, then fails | `rerun_safe: "no"`: a second run charges twice | **not** re-run: hand it to a person |

## 1. Start, in observe mode (about 1 minute)

```sh
docker compose up -d --build
docker compose ps          # wait until `airflow` says (healthy)
```

`REMEDIATOR_POLICY` defaults to `observe`: failures are judged and the decision is recorded,
and Airflow does what it always did.

```sh
docker compose run --rm remediator doctor
```

`doctor` checks the ledger and its migrations, Airflow's API and credentials, the History
Server (a warning here: this stack has no Spark), and which DAGs the policy covers. It prints
the fix for anything wrong.

## 2. Break both tasks and read what it would have done

```sh
docker compose exec airflow airflow dags trigger quickstart_flaky_report
docker compose exec airflow airflow dags trigger quickstart_charge_customer
sleep 45                   # each task fails once, waits Airflow's 5 s, tries again
docker compose run --rm remediator report --days 1
```

Both runs succeeded, because Airflow retried them itself. The report says what the remediator
would have done instead:

```
decisions (O = only observed: nothing was done):
  escalate         1  O
  retry_after      1  O
blocks (a rule would have re-run it, something stopped it):
     1  re-run refused: an output of this job is declared rerun_safe=no and service_unreachable
        may have left a partial write (the rule's action was retry_after) [declared_unsafe]
```

and the charge was made twice, which is what the declaration says must not happen:

```sh
docker compose exec airflow cat /opt/airflow/out/charges.log
```

That is the point of observe mode: you see, on your own failures and before anything changes,
which re-runs a rule would make and which ones it would refuse.

## 3. Act (about 1 minute)

```sh
REMEDIATOR_POLICY=act docker compose up -d       # recreates the airflow container
# wait for (healthy), then:
docker compose exec airflow airflow dags trigger quickstart_flaky_report
docker compose exec airflow airflow dags trigger quickstart_charge_customer
sleep 50
docker compose exec airflow airflow dags list-runs quickstart_flaky_report
docker compose exec airflow airflow dags list-runs quickstart_charge_customer
docker compose exec airflow cat /opt/airflow/out/charges.log
```

* `quickstart_flaky_report` **succeeds**: the rule for a refused connection waits (10 s in this
  demo; the shipped rule waits 300 s) and re-runs.
* `quickstart_charge_customer` **fails and stays failed**, and the charges log has one line:
  the re-run was refused because its output is declared unsafe to write twice.

## 4. Who is told (notify to the log)

Every task the remediator stops or leaves failed for a person is a message. With nothing configured it goes to the
log channel, which is a line in the task's log:

```sh
docker compose exec airflow sh -c 'grep -rh ALERT /opt/airflow/logs | cut -c1-300'
```

```
ALERT held quickstart_charge_customer/charge run manual__... try 1: service_unreachable:
re-run refused: an output of this job is declared rerun_safe=no and service_unreachable may
have left a partial write (the rule's action was retry_after)
```

Slack and a signed webhook are one setting each ([notify.md](notify.md)); the log channel is
always on.

## 5. The kill switch

```sh
docker compose run --rm remediator pause --reason "storage outage"
docker compose exec airflow airflow dags trigger quickstart_flaky_report
sleep 30
docker compose run --rm remediator report --days 1     # the re-run shows up under "blocks": paused
docker compose run --rm remediator resume
```

A pause is read at the next decision of every worker: no restart ([safety-limits.md](safety-limits.md)).

## 6. Clean up

```sh
docker compose down -v        # stops and removes the containers, the network and the data
docker rmi remediator-quickstart:local        # and the image, if you want it gone
```

## What it does not show

* Nothing here runs Spark: the evidence is the task log, so only the failures a plain Airflow
  task's log shows are recognised ([failure-types.md](failure-types.md)). Spark jobs get more
  evidence (pods, the History Server, memory settings it can change): [airflow.md](airflow.md),
  [kubernetes.md](kubernetes.md).
* The login is off and the passwords are the demo's. Do not point this at anything else.
* The 10-second wait is a change to this demo's copy of one rule. See
  [how-it-works.md](how-it-works.md) for what the rules are.

## Going on from here

1. Install the package where your Airflow runs ([install.md](install.md)) and create the
   ledger (`remediator db-init --create-db`). Installing registers the cluster policy.
2. Set `REMEDIATOR_DB_DSN` and `REMEDIATOR_POLICY=observe` for the DAG processor and the
   workers, tag one DAG `remediator`, and run `remediator doctor`.
3. After a few days read `remediator report`. For the jobs it lists under "no declared
   outputs" that are harmless to run again, add the DAG tag `remediator:rerun-safe`; write
   the ones that need more care into `config/job_outputs.yaml`
   ([rerun-safety.md](rerun-safety.md)). Then set `act`.
4. Keep the budgets and the kill switch in mind from the first day of `act`:
   [safety-limits.md](safety-limits.md).
