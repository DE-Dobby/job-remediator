# Quick start stack

Postgres + Airflow 3 with the remediator installed, and two sample DAGs: one that is safe to
re-run and one that must not be re-run. Local only: no login, demo passwords.

```sh
docker compose up -d --build                       # observe mode: records, changes nothing
docker compose run --rm remediator doctor
docker compose run --rm remediator report --days 1
REMEDIATOR_POLICY=act docker compose up -d         # act mode
docker compose down -v                             # stop and remove everything
```

The walkthrough, with what to expect at each step, is [docs/quickstart.md](../../docs/quickstart.md).
`QUICKSTART_PORT` changes the host port of the Airflow UI (default 8080).
