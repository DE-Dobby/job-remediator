import json
import sqlite3
import threading
from contextlib import closing
from dataclasses import asdict, replace
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest

from remediator.bad_records import Limits
from remediator.cli import main
from remediator.demo.integrity import digest, example
from remediator.incremental import Page, Source
from remediator.integrity import csv_page, review


@pytest.fixture
def setup(tmp_path):
    with closing(sqlite3.connect(":memory:")) as db:
        yield (tmp_path.resolve() / "db", *example(tmp_path.resolve(), db), db)


def test_http_resume_and_readback(setup):
    path, batch, registry, reg, db = setup
    requests = []
    data = (b'id,qty\n"a,b",2\n', b'id,qty\nc,4\n')

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            requests.append(self.path)
            if len(requests) == 2:
                self.send_error(503)
                return
            self.send_response(200)
            self.send_header("ETag", "input2")
            self.end_headers()
            self.wfile.write(data[int(self.path[1:])])

        def log_message(self, *args):
            pass

    with HTTPServer(("127.0.0.1", 0), Handler) as server:
        def fetch(plan, cursor):
            # No host or path is built from the cursor.
            index = {None: 0, "more": 1}[cursor]
            with closing(HTTPConnection(*server.server_address, timeout=3)) as client:
                client.request("GET", ("/0", "/1")[index])
                response = client.getresponse()
                if response.status != 200:
                    raise ValueError("secret")
                return csv_page(response.getheader("ETag"), index+1, response.read(),
                                None if index else "more")

        registry["pages"] = replace(registry["pages"], fetch=fetch)
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        try:
            assert review(path, batch, registry).status == "held" and not path.exists()
            first = review(path, batch, registry, write=True, create=True)
            assert first.progress.pages == 1 and "secret" not in repr(first)
            resumed = review(path, batch, registry, write=True)
            assert resumed.publication.stale and resumed.publication.changed == 2
            assert review(path, batch, registry, write=True) == resumed
            assert requests == ["/0", "/1", "/1"]
        finally:
            server.shutdown()
            thread.join()
    assert review(path, batch, backfill=reg).correction == "planned"
    assert not reg.journal.exists()
    done = review(path, batch, backfill=reg, execute=True)
    assert done.status == "verified" and done.consumer.status == "match"
    assert digest(batch.published.path.read_bytes()) == reg.original_sha256
    assert review(path, batch, backfill=reg, execute=True).correction == "complete"
    bad = replace(reg, observe_consumer=lambda: batch.observe())
    assert review(path, batch, backfill=bad, execute=True).status == "held"


@pytest.mark.parametrize("change", [{"authorized": 1}, {"stopped": True}, {"paused": True},
                                    {"remaining": 0}, {"owner": "ledger"},
                                    {"publication": "uncertain"}])
def test_no_authority(setup, change):
    path, batch, registry, reg, db = setup
    changed = replace(reg, probe=lambda w: replace(reg.probe(w), **change))
    result = review(path, batch, registry, create=True, write=True, backfill=changed, execute=True)
    assert result.correction == "held" and not reg.journal.exists()


def test_history_and_replacement(setup):
    path, batch, registry, reg, db = setup
    review(path, batch, registry, create=True, write=True)
    event = dict(job=batch.plan.job, partition=batch.plan.window, version="older",
                 state="failed", at=1, attempt=1)
    held = review(path, batch, backfill=replace(reg, observations=lambda: [event]), execute=True)
    assert held.reason == "unresolved other generation"
    assert review(path, replace(batch, manifest=batch.manifest[::-1])).reason == "verify_manifest"
    for field in ("run_id", "schema_version", "snapshot", "job", "window"):
        other = replace(batch.plan, **{field: "other"})
        assert review(path, replace(batch, plan=other)).progress.status == "held"
    batch.published.path.write_bytes(b"id,qty\nc,0\n")
    assert review(path, batch, backfill=reg, execute=True).status == "held"
    assert not reg.journal.exists()


def test_concurrent_claim_and_unknown_write(setup):
    path, batch, registry, reg, db = setup
    ref = tuple(batch.reference())
    batch = replace(batch, reference=lambda: ref)
    review(path, batch, registry, create=True, write=True)
    entered, release = threading.Event(), threading.Event()

    def transform(inputs):
        entered.set()
        release.wait(5)
        raise RuntimeError("sensitive")

    route = replace(reg, work=replace(reg.work, transform=transform))
    thread = threading.Thread(target=review, args=(path, batch),
                              kwargs=dict(backfill=route, execute=True))
    thread.start()
    try:
        assert entered.wait(5)
        assert review(path, batch, backfill=reg, execute=True).status == "held"
    finally:
        release.set()
        thread.join()
    assert review(path, batch, backfill=reg, execute=True).status == "held"
    assert not reg.consumer.path.exists()


@pytest.mark.parametrize("values", [(), (1, 2)])
def test_sql_aggregate_and_empty(setup, values):
    path, batch, _, _, db = setup
    db.execute("create table lines(id text, qty integer)")
    db.executemany("insert into lines values ('x',?)", [(v,) for v in values])
    plan = replace(batch.plan, columns=(("id", "str"), ("qty", "int")), key=("id", "qty"))
    batch = replace(batch, plan=plan, manifest=None, rule="sum",
                    schema=replace(batch.schema, unique=False),
                    reference=lambda: db.execute("select * from lines"),
                    published=lambda: db.execute("select id,sum(qty) qty from lines group by id"),
                    observe=lambda e=batch.observe(): replace(e, rule="sum", used_version=e.input_version))
    source = Source(lambda p: p.snapshot, lambda p, c: Page(
        p.snapshot, tuple(dict(id="x", qty=v) for v in values), None), lambda p: True)
    assert review(path, batch, {"pages": source}, write=True, create=True).status == "match"
    assert review(path, replace(batch, observe=lambda: replace(batch.observe(), closed=False))).status == "held"


def test_files_and_limits(setup):
    path, batch, registry, reg, db = setup
    files = [b"id,qty\n"] * 500
    files[12] += b'"sensitive\ntext",wrong\n'
    files[-1] += b",\n"

    def fetch(plan, cursor):
        i = int(cursor or 0)
        return csv_page(plan.snapshot, i+1, files[i], str(i+1) if i+1 < len(files) else None)

    registry["pages"] = replace(registry["pages"], fetch=fetch)
    batch = replace(batch, plan=replace(batch.plan, max_attempts=500),
                    manifest=tuple((f"file{i}", digest(data)) for i, data in enumerate(files)))
    assert review(path, batch, registry, create=True, write=True).inspection.status == "hold"
    checked = review(path, replace(batch, limits=Limits(files=500)), backfill=reg, execute=True)
    issues = checked.inspection.issues
    assert checked.status == "held" and "sensitive" not in repr(checked)
    assert asdict(issues[0].location) == dict(alias="file12", record=1, first=2, last=3)
    assert [i.columns for i in issues] == [("qty",), ("id",), ("qty",)]
    assert issues[-1].location.alias == "file499" and not reg.journal.exists()


def test_large_landing(setup):
    path, batch, registry, reg, db = setup
    data = b"id,qty\n" + b"".join(f"{i},1\n".encode() for i in range(100_000))
    batch.published.path.write_bytes(data)
    batch = replace(batch, reference=lambda: (dict(id=str(i), qty=1) for i in range(100_000)),
                    manifest=(("all", digest(data)),),
                    observe=lambda e=batch.observe(): replace(e, used_version=e.input_version))
    registry["pages"] = replace(registry["pages"], fetch=lambda p, c: csv_page(p.snapshot, 1, data, None))
    assert review(path, batch, registry, create=True, write=True).status == "held"
    assert review(path, replace(batch, limits=Limits(rows=100_000))).status == "match"


def test_cli(setup, capsys):
    path, batch, registry, reg, db = setup
    review(path, batch, registry, create=True, write=True)
    reference = path.parent / "sensitive.csv"
    reference.write_bytes(reg.work.transform({}))
    config = path.parent / "inventory.json"
    config.write_text(json.dumps(dict(
        plan=asdict(batch.plan), database=str(path), manifest=batch.manifest,
        columns=[asdict(c) for c in batch.schema.columns], keys=batch.schema.keys,
        files=[dict(alias="input", path=str(reference))], rule=batch.rule,
        reference=dict(alias="input", path=str(reference)), evidence=asdict(batch.observe()),
        published=dict(alias="old", path=str(batch.published.path)))))
    for op, status in zip(("progress", "inspect", "compare", "review"),
                          ("complete", "valid", "difference", "difference")):
        main(["integrity", op, str(config), "--json"])
        out = capsys.readouterr().out
        assert json.loads(out)["status"] == status
        assert not any(token in out for token in ("sensitive", str(path), "a,b", "input2",
                                                  batch.manifest[0][1]))


def test_partial_candidate_and_claim_are_held(setup):
    path, batch, registry, reg, db = setup
    faulty = replace(reg.work, transform=lambda _: b"id,qty\nc,4\n")
    result = review(path, batch, registry, create=True, write=True,
                    backfill=replace(reg, work=faulty), execute=True)
    assert result.reason == "invalid result"
    assert review(path, batch, backfill=reg, execute=True).status == "held"
    assert not reg.consumer.path.exists()


def test_duplicate_missing_and_inventory_conflict(setup):
    path, batch, registry, reg, db = setup
    batch.published.path.write_bytes(b"id,qty\nc,4\nc,4\n")
    result = review(path, batch, registry, create=True, write=True)
    assert result.publication.missing == result.publication.duplicate == 1
    assert result.output_records.issues[0].reason == "duplicate"
    assert review(path, replace(batch, observe=lambda: replace(
        batch.observe(), run_id="other"))).status == "held"
    with closing(sqlite3.connect(path)) as store, store:
        store.execute("update landing set payload='{}'")
    assert review(path, batch).reason == "receipt_or_value_damage"


def test_generation_switch_during_landing(setup):
    path, batch, registry, reg, db = setup
    old = batch.observe()
    other = replace(old, output_version="replacement")
    sequence = iter((old, other, other))
    changed = replace(batch, observe=lambda: next(sequence, old))
    result = review(path, changed, registry, create=True, write=True, backfill=reg, execute=True)
    assert result.status == "held" and not reg.journal.exists()
