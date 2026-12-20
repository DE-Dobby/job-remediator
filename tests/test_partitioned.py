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
