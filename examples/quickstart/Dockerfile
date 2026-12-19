# Airflow 3 with the remediator installed and its cluster policy in place. Built from the
# repository root: `docker compose build` in this directory does that (docker-compose.yml).
FROM apache/airflow:3.3.2

USER root
COPY pyproject.toml README.md LICENSE /src/
COPY remediator /src/remediator
COPY infra/sql /src/infra/sql
RUN chown -R airflow:0 /src

USER airflow
# Airflow's own packages already satisfy the two dependencies (psycopg2-binary, PyYAML).
RUN pip install --no-cache-dir /src
# Airflow imports this module from $AIRFLOW_HOME/config and hands every task to it. With
# REMEDIATOR_POLICY unset or off it touches nothing.
COPY --chown=airflow:0 infra/airflow/config/airflow_local_settings.py /opt/airflow/config/
