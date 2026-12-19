"""`remediator db-init` and what the package ships for it.

The tests against a Postgres are skipped unless REMEDIATOR_TEST_DSN is set (see
tests/test_ledger_db.py). They work in throwaway schemas and one throwaway database.
"""
import os
import pathlib
import uuid

import pytest

from remediator import cli, dbinit

ROOT = pathlib.Path(__file__).resolve().parent.parent
DSN = os.environ.get("REMEDIATOR_TEST_DSN")
needs_db = pytest.mark.skipif(not DSN, reason="REMEDIATOR_TEST_DSN is not set")


def test_the_sql_is_found_and_every_file_has_a_place():
    directory = dbinit.sql_dir()
    names = [f.name for f in dbinit.migrations(directory)]
    assert names == sorted(names) and names[0] == "03-ops-migrate-seams.sql"
    assert "20-ops-migrate-notify-promotion.sql" in names     # found without a list
    assert len(names) == len({name[:2] for name in names})
    assert "24-ops-migrate-result-size-hot-key.sql" in names
    assert "26-ops-migrate-review.sql" in names
    assert sorted(f.name for f in directory.glob("*.sql")) == sorted(
        [dbinit.SCHEMA, dbinit.SEED, *names])


def test_pyproject_lists_every_package():
    tomllib = pytest.importorskip("tomllib")
    project = tomllib.loads((ROOT / "pyproject.toml").read_text())
    listed = set(project["tool"]["setuptools"]["packages"]) - {"remediator.sql"}
    found = {".".join(p.parent.relative_to(ROOT).parts)
             for p in (ROOT / "remediator").rglob("__init__.py")}
    assert listed == found
    assert project["project"]["scripts"] == {"remediator": "remediator.cli:main"}


def test_dsn_wins_over_the_separate_settings(monkeypatch):
    monkeypatch.setattr(dbinit.config, "DB_DSN", "postgresql://a:b@h:1/x")
    assert dbinit.connection_params("host=other dbname=y user=u")["host"] == "other"
    p = dbinit.connection_params()
    assert (p["host"], p["port"], p["dbname"], p["user"], p["password"]) == ("h", "1", "x", "a", "b")
    assert p["connect_timeout"] == dbinit.config.DB_CONNECT_TIMEOUT_S


def test_db_init_reports_a_server_it_cannot_reach(capsys):
    with pytest.raises(SystemExit) as exc:
        cli.main(["db-init", "--dsn", "host=127.0.0.1 port=1 user=u dbname=d connect_timeout=2"])
    assert str(exc.value).startswith("db-init: ")


@pytest.fixture
def schema_conn():
    """A connection whose search_path is one empty throwaway schema."""
    import psycopg2
    conn = psycopg2.connect(DSN)
    schema = f"t_{uuid.uuid4().hex[:12]}"
    with conn.cursor() as cur:
        cur.execute(f"CREATE SCHEMA {schema}")
        cur.execute(f"SET search_path TO {schema}")
    conn.commit()
    yield conn
    conn.rollback()
    with conn.cursor() as cur:
        cur.execute(f"DROP SCHEMA {schema} CASCADE")
    conn.commit()
    conn.close()


def _one(conn, sql):
    with conn.cursor() as cur:
        cur.execute(sql)
        row = cur.fetchone()
    conn.commit()
    return row


@needs_db
def test_init_creates_the_ledger_and_a_second_run_changes_nothing(schema_conn):
    first = dbinit.init(schema_conn)
    assert first["schema_created"] and (first["error_types"], first["rules"]) == (55, 67)
    assert first["migrations"] == [f.name for f in dbinit.migrations()]
    # The newest migration ran: what an attempt showed about its write has its columns.
    assert _one(schema_conn, """SELECT count(*) FROM information_schema.columns
                                WHERE table_schema = current_schema() AND (table_name, column_name)
                                   IN (('decision', 'rerun_evidence'),
                                       ('job_output', 'write_evidence'))""") == (2,)
    with schema_conn.cursor() as cur:
        cur.execute("UPDATE remediation_rules SET delay_s = 1234 "
                    "WHERE error_code = 'commit_conflict'")
        cur.execute("INSERT INTO failures (app_name, unit_uid, job_name, error_code) "
                    "VALUES ('kept-app', 'name:kept-app', 'kept', 'unknown')")
    schema_conn.commit()
    second = dbinit.init(schema_conn)
    assert not second["schema_created"]
    assert (second["error_types"], second["rules"]) == (55, 67)
    # A rule somebody changed and a stored failure are still as they were.
    assert _one(schema_conn, "SELECT DISTINCT delay_s FROM remediation_rules "
                             "WHERE error_code = 'commit_conflict'") == (1234,)
    assert _one(schema_conn, "SELECT count(*) FROM failures") == (1,)


@needs_db
def test_init_upgrades_a_ledger_that_stopped_at_an_older_migration(schema_conn):
    directory = dbinit.sql_dir()
    with schema_conn.cursor() as cur:
        cur.execute((directory / dbinit.SCHEMA).read_text())
        cur.execute(dbinit.migrations(directory)[0].read_text())
    schema_conn.commit()
    result = dbinit.init(schema_conn)
    assert not result["schema_created"] and result["rules"] == 67
    assert _one(schema_conn, "SELECT to_regclass('decision') IS NOT NULL") == (True,)
    # Migration 10 ran: the memory rule steps relative to the job's own value.
    assert _one(schema_conn, "SELECT steps, step_by->>'factor' FROM remediation_rules "
                             "WHERE error_code = 'heap'") == (None, "2")
    assert _one(schema_conn, "SELECT to_regclass('override_stepdown') IS NOT NULL") == (True,)


@needs_db
def test_a_failed_run_leaves_nothing_behind(schema_conn, monkeypatch, tmp_path):
    for f in dbinit.sql_dir().glob("*.sql"):
        (tmp_path / f.name).write_text(f.read_text())
    (tmp_path / "99-ops-migrate-broken.sql").write_text("SELECT no_such_function();")
    monkeypatch.setattr(dbinit, "sql_dir", lambda: tmp_path)
    import psycopg2
    with pytest.raises(psycopg2.Error):
        dbinit.init(schema_conn)
    assert _one(schema_conn, "SELECT to_regclass('error_types') IS NULL") == (True,)


@needs_db
def test_the_command_creates_the_database_when_asked(capsys):
    import psycopg2
    import psycopg2.extensions
    params = psycopg2.extensions.parse_dsn(DSN)
    name = f"dbinit_{uuid.uuid4().hex[:12]}"
    dsn = psycopg2.extensions.make_dsn(DSN, dbname=name)
    try:
        with pytest.raises(SystemExit) as exc:      # not there, and not asked to create it
            cli.main(["db-init", "--dsn", dsn])
        assert name in str(exc.value)
        assert cli.main(["db-init", "--dsn", dsn, "--create-db"]) == 0
        assert cli.main(["db-init", "--dsn", dsn, "--create-db"]) == 0
        out = capsys.readouterr().out.splitlines()
        assert out[0].startswith("database created: ") and "schema created" in out[1]
        assert "schema already there" in out[2] and "55 error types, 67 rules" in out[2]
    finally:
        admin = psycopg2.connect(**params)
        admin.autocommit = True
        with admin.cursor() as cur:
            cur.execute(f"DROP DATABASE IF EXISTS {name}")
        admin.close()
