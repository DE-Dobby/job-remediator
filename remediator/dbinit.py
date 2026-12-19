"""Create the ledger in a Postgres: the schema, every migration, then the seed.

    remediator db-init [--dsn DSN] [--create-db]

Safe to run again, and what an upgrade runs: the schema is created only when it is not
there, the migrations add only what is missing, and the seed inserts only the error
types and rules that are absent, so a rule changed with an UPDATE keeps its change. All
of it is one transaction, so a run that fails leaves the database as it was, and two
runs at once take turns.

The SQL is infra/sql in a checkout and remediator/sql in an installed package. A
migration is any file named NN-ops-migrate-*.sql; they run in name order.
"""
from __future__ import annotations

import pathlib

import psycopg2
import psycopg2.errors
import psycopg2.extensions
import psycopg2.sql

from remediator import config

SCHEMA = "01-ops-schema.sql"
SEED = "02-ops-seed.sql"
MIGRATIONS = "*-ops-migrate-*.sql"
# Any constant: two db-init runs on one database wait for each other on it.
LOCK = 7_203_951_101


def sql_dir() -> pathlib.Path:
    """Return the directory holding the ledger's SQL files."""
    here = pathlib.Path(__file__).resolve().parent
    for path in (here / "sql", here.parent / "infra" / "sql"):
        if (path / SCHEMA).is_file():
            return path
    raise FileNotFoundError(f"the ledger's SQL files are neither in {here / 'sql'} nor in "
                            f"{here.parent / 'infra' / 'sql'}")


def migrations(directory: pathlib.Path | None = None) -> list[pathlib.Path]:
    """Return the migration files in the order they are applied."""
    return sorted((directory or sql_dir()).glob(MIGRATIONS))


def connection_params(dsn: str | None = None) -> dict:
    """Return psycopg2.connect() keywords for the ledger.

    Args:
        dsn: a libpq connection string or URL. Without it REMEDIATOR_DB_DSN is used,
            then the REMEDIATOR_DB_* settings (config.py).
    """
    dsn = dsn or config.DB_DSN
    if dsn:
        params = psycopg2.extensions.parse_dsn(dsn)
    else:
        user, password = config.db_credentials()
        params = {"host": config.DB_HOST, "port": config.DB_PORT, "dbname": config.DB_NAME,
                  "user": user, "password": password}
    params.setdefault("connect_timeout", config.DB_CONNECT_TIMEOUT_S)
    return params


def create_database(params: dict) -> bool:
    """Create the database `params` names if the server does not have it.

    The server is reached through its `postgres` database with the same credentials.

    Returns:
        True when the database was created, False when it was already there.
    """
    name = params.get("dbname") or params.get("user")
    conn = psycopg2.connect(**{**params, "dbname": "postgres"})
    conn.autocommit = True      # CREATE DATABASE cannot run inside a transaction
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT 1 FROM pg_database WHERE datname = %s", (name,))
            if cur.fetchone():
                return False
            try:
                cur.execute(psycopg2.sql.SQL("CREATE DATABASE {}").format(
                    psycopg2.sql.Identifier(name)))
            except psycopg2.errors.DuplicateDatabase:    # somebody else just did
                return False
        return True
    finally:
        conn.close()


def init(conn) -> dict:
    """Apply the schema, the migrations and the seed on an open connection, and commit.

    Tables go to the first schema of the connection's search_path.

    Returns:
        schema_created (False when the tables were already there), migrations (file
        names, in the order applied), and the row counts of error_types and
        remediation_rules after the seed.
    """
    directory = sql_dir()
    files = migrations(directory)
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT pg_advisory_xact_lock(%s)", (LOCK,))
            cur.execute("SELECT to_regclass('error_types') IS NULL")
            fresh = cur.fetchone()[0]
            if fresh:
                cur.execute((directory / SCHEMA).read_text())
            for f in files:
                cur.execute(f.read_text())
            cur.execute((directory / SEED).read_text())
            # What this database has had applied, for `remediator doctor`. Every file runs on
            # every db-init, so a name is written once and kept.
            for name in (SCHEMA, *(f.name for f in files), SEED):
                cur.execute("INSERT INTO schema_migration (name) VALUES (%s) "
                            "ON CONFLICT DO NOTHING", (name,))
            cur.execute("SELECT (SELECT count(*) FROM error_types), "
                        "(SELECT count(*) FROM remediation_rules)")
            error_types, rules = cur.fetchone()
        conn.commit()
    except BaseException:
        conn.rollback()
        raise
    return {"schema_created": fresh, "migrations": [f.name for f in files],
            "error_types": error_types, "rules": rules}


def run(dsn: str | None = None, create_db: bool = False, log=print) -> dict:
    """Initialize the ledger the settings or `dsn` point at. See the module docstring.

    Args:
        create_db: create the database first when the server does not have it.
    """
    params = connection_params(dsn)
    where = (f"{params.get('dbname') or params.get('user')} on "
             f"{params.get('host') or 'the local socket'}"
             + (f":{params['port']}" if params.get("port") else ""))
    if create_db and create_database(params):
        log(f"database created: {where}")
    try:
        conn = psycopg2.connect(**params)
    except psycopg2.OperationalError as exc:
        if not create_db and "does not exist" in str(exc):
            raise RuntimeError(f"{str(exc).strip()} (--create-db creates it)") from exc
        raise
    try:
        result = init(conn)
    finally:
        conn.close()
    log(f"{where}: schema {'created' if result['schema_created'] else 'already there'}, "
        f"{len(result['migrations'])} migration(s) run, "
        f"{result['error_types']} error types, {result['rules']} rules")
    return result
