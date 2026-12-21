"""A bounded recovery releases one complete, independently verified batch."""
from unittest.mock import Mock

import pytest

from remediator import partitioned as p


ROWS = [(7, 3), (1, -5), (4, 6)]


def recover(rows=ROWS, **overrides):
    plan = dict(chunk_size=2, max_chunks=2, process=lambda chunk: chunk,
                verify=lambda source, result: source == result, authorize=lambda: True)
    return p.recover(rows, **{**plan, **overrides})


def test_source_order_and_full_values_even_when_chunk_returns_out_of_order():
    calls = []

    def process(chunk):
        calls.append(chunk)
        return ((k, value * 2) for k, value in reversed(chunk))

    def verify(source, result):
        return result == [(k, value + value) for k, value in source]

    assert recover(iter(ROWS), process=process, verify=verify) == [(7, 6), (1, -10), (4, 12)]
    assert calls == [ROWS[:2], ROWS[2:]]


@pytest.mark.parametrize("limit", [0, -1, True, 1.5, "2", None])
@pytest.mark.parametrize("name", ["chunk_size", "max_chunks"])
def test_requires_positive_integer_limits(name, limit):
    with pytest.raises(p.Blocked):
        recover(**{name: limit})


@pytest.mark.parametrize("rows", [
    [], ROWS + [ROWS[0]], [(True, 1)], [(1.0, 1)], [(None, 1)], [(" ", 1)],
    [[]], [{"missing": 1}], ["abc"], [(1, object())], [(1, float("nan"))],
])
def test_validate_whole_source_before_processing(rows):
    process = Mock()
    with pytest.raises(p.Blocked):
        recover(rows, process=process)
    process.assert_not_called()


@pytest.mark.parametrize("bad", [[], [(7, 3)], [(7, 3), (7, 3)], [(7, 3), (4, 6)],
                                  [(7, 3), (True, -5)], [(7, 3), ("1", -5)]])
def test_reject_partial_duplicate_or_wrong_chunk_even_if_verifier_would_approve(bad):
    verify = Mock(return_value=True)
    with pytest.raises(p.Blocked):
        recover(process=lambda _: bad, verify=verify)
    verify.assert_not_called()


def test_no_partial_release_after_wrong_value_in_last_chunk():
    def process(chunk):
        return chunk if len(chunk) == 2 else [(4, 7)]

    released = []
    with pytest.raises(p.Blocked):
        released.extend(recover(process=process))
    assert released == []


@pytest.mark.parametrize("where, expected", [("source", 5), ("first", 3), ("last", 2)])
def test_consume_at_most_one_excess_record(where, expected):
    seen = []

    def endless():
        for i in range(100):
            seen.append(i)
            yield i, i

    def process(chunk):
        return endless() if where == "first" or len(chunk) == 1 else chunk

    with pytest.raises(p.Blocked):
        recover(endless() if where == "source" else ROWS, process=process)
    assert len(seen) == expected


@pytest.mark.parametrize("name", ["process", "verify", "authorize"])
def test_missing_callback(name):
    with pytest.raises(p.Blocked):
        recover(**{name: None})


@pytest.mark.parametrize("answer", [False, None, 1, "yes", [True]])
@pytest.mark.parametrize("name", ["authorize", "verify"])
def test_only_explicit_true_can_release(name, answer):
    with pytest.raises(p.Blocked):
        recover(**{name: lambda *args: answer})


@pytest.mark.parametrize("deny, reads, processed", [(0, 0, 0), (1, 3, 0), (2, 3, 1), (3, 3, 2)])
def test_revocation_before_read_each_chunk_and_release(deny, reads, processed):
    seen = []

    def source():
        for row in ROWS:
            seen.append(row)
            yield row

    permit = Mock(side_effect=[True] * deny + [False])
    process = Mock(side_effect=lambda chunk: chunk)
    with pytest.raises(p.Blocked):
        recover(source(), process=process, authorize=permit)
    assert (len(seen), process.call_count, permit.call_count) == (reads, processed, deny + 1)


@pytest.mark.parametrize("where", ["source", "process", "verify", "authorize"])
def test_errors_even_after_yielding_expected_rows(where):
    def fail(*args):
        raise RuntimeError("source detail")

    def broken(rows):
        yield from rows
        fail()

    options = {"source": {"rows": broken(ROWS)}, "process": {"process": broken},
               "verify": {"verify": fail}, "authorize": {"authorize": fail}}
    with pytest.raises(p.Blocked) as error:
        recover(**options[where])
    assert "source detail" not in str(error.value)


def test_callbacks_cannot_change_original_or_validated_rows_by_reference():
    rows = [{"id": "x", "amount": [2]}, {"id": "y", "amount": [4]}]
    shared = []

    def process(chunk):
        for previous in shared:
            previous["amount"].clear()
        chunk[0]["amount"][0] *= 3
        shared.extend(chunk)
        return chunk

    def verify(source, result):
        shared.extend(source + result)
        return result == [{"id": source[0]["id"], "amount": [source[0]["amount"][0] * 3]}]

    result = recover(rows, key="id", chunk_size=1, process=process, verify=verify)
    for record in shared:
        record.clear()
    assert rows == [{"id": "x", "amount": [2]}, {"id": "y", "amount": [4]}]
    assert result == [{"id": "x", "amount": [6]}, {"id": "y", "amount": [12]}]


def test_verifier_cannot_fix_values_before_approving():
    def verify(source, result):
        result[:] = source
        return True

    with pytest.raises(p.Blocked):
        recover(process=lambda chunk: [(k, 0) for k, _ in chunk], verify=verify)


def test_snapshot_each_yield_when_iterator_reuses_a_record():
    def stream(rows):
        buffer = []
        for row in rows:
            buffer[:] = row
            yield buffer
        buffer.clear()

    assert recover(stream(ROWS), process=stream) == [list(row) for row in ROWS]


@pytest.mark.parametrize("before, after", [(True, 1), (1, 1.0), (-0.0, 0.0), ({1: 0}, {True: 0})])
def test_equal_values_of_different_types_cannot_hide_verifier_mutation(before, after):
    def verify(source, result):
        result[0][1] = after
        return True

    with pytest.raises(p.Blocked):
        recover([[2, before]], verify=verify)


# ---------------------------------------------------------------- consistent messages

@pytest.mark.parametrize("raised", [RuntimeError("source detail"), p.Blocked("source detail"),
                                    KeyError("source detail")])
@pytest.mark.parametrize("where", ["source", "process", "verify", "authorize"])
def test_callback_errors_of_any_kind_read_the_same_and_leak_nothing(where, raised):
    def fail(*args):
        raise raised

    def broken(rows):
        yield from rows
        fail()

    options = {"source": {"rows": broken(ROWS)}, "process": {"process": broken},
               "verify": {"verify": fail}, "authorize": {"authorize": fail}}
    with pytest.raises(p.Blocked) as error:
        recover(**options[where])
    message = str(error.value)
    assert "source detail" not in message and where in message
    assert error.value.__cause__ is None


def test_our_own_refusals_keep_their_clear_messages():
    with pytest.raises(p.Blocked, match="too many rows"):
        recover(ROWS + [(9, 9), (10, 10)])
    with pytest.raises(p.Blocked, match="duplicate row key"):
        recover(ROWS + [ROWS[0]])
    with pytest.raises(p.Blocked, match="not authorized"):
        recover(authorize=lambda: False)


# ---------------------------------------------------------------- not a per-row calculation

@pytest.mark.parametrize("kind", ["join", "aggregate", "window", "filter", "", None, 1])
@pytest.mark.parametrize("entry", ["recover", "stream"])
def test_declared_non_per_row_work_is_refused_before_any_row_is_read(kind, entry):
    seen, process = [], Mock()
    rows = (seen.append(r) or r for r in ROWS)
    call = recover if entry == "recover" else stream
    with pytest.raises(p.Blocked, match="cannot be verified chunk by chunk") as error:
        call(rows, process=process, computation=kind)
    assert "joins, aggregations" in str(error.value)
    assert seen == [] and process.call_count == 0


def test_an_aggregate_or_filter_changes_the_row_set_and_is_blocked_with_a_reason():
    total = lambda chunk: [(chunk[0][0], sum(v for _, v in chunk))]   # noqa: E731
    for call in (recover, stream):
        with pytest.raises(p.Blocked, match="one result per input row"):
            call(process=total)
        with pytest.raises(p.Blocked, match="one result per input row"):
            call(process=lambda chunk: chunk[:1])


def test_a_calculation_that_looks_at_its_neighbours_is_blocked_by_the_probe():
    # one result per row, but each row also carries its chunk's total: a window function
    def windowed(chunk):
        total = sum(v for _, v in chunk)
        return [(k, v, total) for k, v in chunk]

    def check(source, result):
        return True
    with pytest.raises(p.Blocked, match="depend on the other rows"):
        stream(sorted(ROWS)[:2], process=windowed, verify=check, chunk_size=2)
    # the probe is off in recover(): the caller's verify() is then the only check
    assert len(recover(process=windowed, verify=check)) == 3


# ---------------------------------------------------------------- recover_stream

def stream(rows=None, **overrides):
    rows = sorted(ROWS) if rows is None else rows
    kept = []
    plan = dict(chunk_size=2, max_chunks=2, process=lambda chunk: chunk,
                verify=lambda source, result: source == result, authorize=lambda: True,
                stage=lambda i, records: kept.append((i, records)), computation="per_row")
    got = p.recover_stream(rows, **{**plan, **overrides})
    return got if overrides.get("stage") else (got, kept)


def test_stream_stages_each_verified_chunk_in_order():
    count, kept = stream()
    assert count == 3 and kept == [(0, [(1, -5), (4, 6)]), (1, [(7, 3)])]


def test_stream_needs_ascending_keys_of_one_type_so_duplicates_cannot_hide():
    for rows in ([(4, 6), (1, -5)], [(1, 1), (1, 2)], [(1, 1), ("2", 2)], [("b", 1), ("a", 2)]):
        discarded = []
        with pytest.raises(p.Blocked, match="strictly ascending"):
            stream(rows, discard=lambda: discarded.append(1))
        assert discarded == [1]
    assert stream([("a", 1), ("b", 2)], key=0)[0] == 2


def test_stream_discards_what_it_staged_when_a_late_chunk_fails():
    staged, discarded = [], []

    def process(chunk):
        return chunk if chunk[0][0] != 7 else [(7, 99)]

    with pytest.raises(p.Blocked, match="unverified"):
        stream(process=process, stage=lambda i, r: staged.append(i),
               discard=lambda: discarded.append(len(staged)))
    assert staged == [0] and discarded == [1]


def test_stream_reads_at_most_one_row_past_the_limit():
    seen = []

    def endless():
        for i in range(1, 1000):
            seen.append(i)
            yield i, i

    with pytest.raises(p.Blocked, match="too many rows"):
        stream(endless(), chunk_size=2, max_chunks=2)
    assert len(seen) == 5


@pytest.mark.parametrize("deny, staged", [(0, 0), (1, 0), (2, 1), (3, 2)])
def test_stream_rechecks_permission_before_each_chunk_and_at_the_end(deny, staged):
    permit = Mock(side_effect=[True] * deny + [False])
    kept = []
    with pytest.raises(p.Blocked, match="not authorized"):
        stream(authorize=permit, stage=lambda i, r: kept.append(i))
    assert len(kept) == staged


@pytest.mark.parametrize("raised", [RuntimeError("secret detail"), p.Blocked("secret detail")])
def test_stream_stage_and_discard_errors_leak_nothing(raised):
    def fail(*args):
        raise raised

    with pytest.raises(p.Blocked) as error:
        stream(stage=fail)
    assert "secret detail" not in str(error.value) and "stage" in str(error.value)
    with pytest.raises(p.Blocked) as error:
        stream([(2, 1), (1, 1)], discard=fail)
    assert "strictly ascending" in str(error.value)


def test_stream_memory_is_bounded_by_the_chunk_not_the_batch():
    import tracemalloc

    def rows(n):
        return ((i, "x" * 200) for i in range(n))

    def peak(call):
        tracemalloc.start()
        try:
            call()
            return tracemalloc.get_traced_memory()[1]
        finally:
            tracemalloc.stop()

    n, size = 20000, 100
    common = dict(process=lambda c: c, verify=lambda s, r: s == r, authorize=lambda: True,
                  chunk_size=size, max_chunks=n // size)
    held = peak(lambda: p.recover(rows(n), **common))
    streamed = peak(lambda: p.recover_stream(rows(n), stage=lambda i, r: None,
                                             computation="per_row", probe=False, **common))
    assert streamed * 10 < held


def test_probe_accepts_an_independent_calculation_with_fresh_large_values():
    # results computed twice are equal but not the same objects (ints > 256, floats, text)
    def scale(chunk):
        return [(k, v * 1000, float(v) / 7, f"row-{k}-{v}") for k, v in chunk]

    count = stream([(i, i + 500) for i in range(1, 6)], chunk_size=3, max_chunks=2,
                   process=scale, verify=lambda s, r: [x[0] for x in s] == [x[0] for x in r])
    assert count[0] == 5


def test_the_documented_example_runs():
    import pathlib
    import re
    text = (pathlib.Path(__file__).resolve().parent.parent / "docs" / "partitioned.md").read_text()
    [code] = re.findall(r"```python\n(.*?)```", text, re.S)
    exec(compile(code, "partitioned.md", "exec"), {})
