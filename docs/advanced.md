# Advanced

The remediator's core is the rules, the re-run safety check, the kill switch and the budgets
(see the [README](../README.md) and [how-it-works.md](how-it-works.md)). Everything on this
page is layered on top of that and optional: each part can be left off, and none of it can
turn a re-run on that the rules and the safety check would not make.

| Part | What it adds | Detail |
|---|---|---|
| Judges: Jev, a local language model, a small classifier | scores for the candidate actions, in shadow; promotable per error type to a one-way `suggest` gate | below, [judges.md](judges.md), [jev.md](jev.md), [classifier.md](classifier.md) |
| The knowledge graph (lineage, ontology) | six questions about shared causes; one incident and one alert for an outage | below, [ontology.md](ontology.md) |
| The exception to fix catalog | candidate fixes and their sources for what a failure raised | below, [ontology.md](ontology.md) (section 10) |
| The new-error inbox | failures no catalogued exception explains, what a person did about them | below, [ontology.md](ontology.md) (section 11) |
| Public evaluation | the classifier and rules run offline on traces other people recorded | below, [evaluation.md](evaluation.md) |

## Judges (optional)

Up to three models can score the candidates: Jev (an external
service), a language model you run locally through Ollama, and a small classifier
trained on the ledger. All run in **shadow** by default: their scores are stored and
compared with what happened, and decide nothing until you promote one for an error
type: `remediator policy set <type> --mode suggest` lets a judge escalate a re-run it
rejects (it can only make a decision more careful); `--mode auto` is refused until
`remediator policy check` shows enough replayed decisions and no unsafe allow
([judges.md](judges.md#promoting-a-judge-shadow-suggest-auto),
[jev.md](jev.md),
[classifier.md](classifier.md)). A chat model can add advice on an escalated
failure, never a decision ([advice.md](advice.md)).

## The knowledge graph

Failures are judged one at a time, but their causes are often shared: one table with several
writers, a late upstream job, a catalog that is down. The graph records, while each failure
is judged, which tables a job reads and writes, which catalog, object store and node it
used and what it waits for, and asks six questions about them
([ontology.md](ontology.md), section 1). It can only add caution: an escalation
when an upstream run failed, a bounded wait when a shared resource is failing, one incident
and one alert for an outage.

```sh
remediator graph demo --dsn "host=localhost user=postgres"   # a scratch schema, dropped after
remediator graph ask q3 --failure 42
remediator graph export --format html --out graph.html
```

The demo replays a synthetic scenario through the real judgment code and needs a Postgres
you may create a schema in; with `JEV_API_KEY` set it also shows live Jev scores next to the
rule's decision. It shows what the code does; it is not evidence that it helps in
production ([limitations](limitations.md#the-graph)).

## Exception to fix catalog

The graph also holds a catalog of exceptions that the software in the stack can raise, each
linked to candidate fixes and to the page it comes from (the source at a pinned version, or
the documentation). Ask it what to do about a failure or a name:

```sh
remediator graph load-exceptions --projects $D/projects --corpus $D/corpus   # once; $D: see docs/evaluation.md
remediator graph ask fixes --failure 42
remediator graph ask fixes --exception AGGREGATE_OUT_OF_MEMORY
remediator graph exception-coverage
```

- **Provenance** on every entry: `source-backed`, `codex-reviewed` (a second reader checked
  it against a source), `agent-judged`, `needs-evidence` or `learned-from-resolution`.
  Entries nobody could settle only escalate.
- **No fix says "safe to re-run".** A fix is `conditional`, `unsafe` or `n/a`; a catalog
  entry never turns a re-run on by itself.
- **Covered**: Spark error conditions, Iceberg (Java, Rust, REST spec), PyIceberg, Airflow
  and its providers, Hadoop/S3A and the JVM, Python, Kubernetes, Docker, Spark Standalone
  and spark-operator, S3, SeaweedFS, Polaris, PostgreSQL with psycopg and SQLAlchemy,
  StarRocks with PyMySQL, Keycloak, boto3, requests/urllib3, paramiko, the AWS SDK v2,
  pyarrow, s3fs, OpenDAL, Paimon, Lance, NGINX, OAuth2 Proxy, FastAPI/Uvicorn,
  Prometheus, Grafana, Vector and Superset.
- **Static, not run.** The catalog was read from sources and documentation, and checked
  by a second reader, not reproduced on a cluster. Where the cause is not known from the
  name alone (for example a Spark "out of memory" condition that does not say heap or
  native memory) the entry escalates.

Details and the graph model: [ontology.md](ontology.md), section 10;
the entries and how they were judged: [evaluation.md](evaluation.md).

## New errors and what a person did about them

The catalog is a snapshot. A failure that no catalogued exception explains becomes a
*candidate* (a normalised template, first and last seen, a count, example failures). When
a person fixes one, the fix is recorded and can become a catalog entry after approval:

```sh
remediator errors new --since 3d                       # candidates
remediator resolve 42 --action config_change --key executor.memory --old 4g --new 8g
remediator errors promote --exception 7                # waits for approval
remediator errors promote --approve 7                  # or --reject 7
remediator export training --since 7d --out resolutions.jsonl
```

A promoted entry is context for the next person; it does not turn on a re-run. The training
export holds an allow-listed error context, the chosen fix and whether the next run
succeeded: no job, run, pod or user names, no configuration, no raw log. Everything stored
or exported for this goes through `remediator/redact.py` first (credentials in URLs and
connection strings, tokens, keys, e-mail and IP addresses, host names). Redaction is by
pattern and not a guarantee: the original text stays in the ledger and is never exported.
See [ontology.md](ontology.md), section 11.

## Evaluating on public data

`remediator eval public` runs the same classifier and rules over failures that other people
recorded (Hadoop, Philly and Google cluster traces, Loghub-2.0, GitHub Actions runs, a
corpus of Stack Overflow, JIRA and GitHub reports) and over what each project says it can
throw. It runs offline and writes nothing. No dataset is in this repository: the fetch
commands, licences, splits (each source has its own held-out slice) and how to read every
number are in [evaluation.md](evaluation.md).

```sh
remediator eval public --dataset catalog --path $D/projects
remediator eval public --dataset loghub-hadoop --path $D/loghub-hadoop --split dev
```
