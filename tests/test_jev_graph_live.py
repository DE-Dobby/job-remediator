"""Two real Jev calls about a state that carries graph facts. Opt in, it costs a little:

    set -a; . ./.env; set +a          # JEV_API_KEY, from your own environment
    REMEDIATOR_JEV_LIVE=1 python -m pytest tests/test_jev_graph_live.py

Skipped unless both REMEDIATOR_JEV_LIVE=1 and JEV_API_KEY are set. It checks that the
real API accepts the state, answers a probability for it, and that the state it sent holds
no name; it does not check that the score is any good.
"""
import json
import os

import pytest

from remediator import jev, shadow
from remediator.core import RunIdentity
from remediator.graph import context

pytestmark = pytest.mark.skipif(
    not (os.environ.get("REMEDIATOR_JEV_LIVE") == "1" and os.environ.get("JEV_API_KEY")),
    reason="set REMEDIATOR_JEV_LIVE=1 and JEV_API_KEY to call the real Jev")


def _state(with_graph: bool) -> dict:
    ctx = {"error_code": "commit_conflict",
           "q1": {"known_targets": True, "writers": 2, "failures": [{}, {}]},
           "q2": {"upstream": [], "worst": None}, "q3": [], "q6": {"similar": []},
           "q4": {"neighbour_jobs": 2, "neighbours": {"retry_after": {
               "succeeded": 1, "failed_same": 1, "failed_other": 0}}}}
    return shadow.build_context(
        run=RunIdentity("job", "r", 1), cls={"error_code": "commit_conflict",
                                              "failure_mode": "commit_failed"},
        signal_keys=["exception=CommitFailedException"], max_tries=3, group=None,
        candidate={"kind": "retry_after", "delay_s": 240}, evidence=None, precedent=None,
        ladder=None, graph=context.facts(ctx, "retry_after") if with_graph else None)


def test_the_real_api_scores_a_state_with_and_without_graph_facts(monkeypatch):
    monkeypatch.undo()      # the suite removes the key and the network for every test; not here
    client = jev.from_env()
    answers = []
    for with_graph in (True, False):
        state = _state(with_graph)
        assert jev.unsafe_strings(state) == []
        answers.append(client.score(state))
    assert [a.status for a in answers] == [jev.OK, jev.OK], answers
    assert all(0.0 <= a.score <= 1.0 for a in answers)
    leaked = os.environ["JEV_API_KEY"] in json.dumps(_state(True))
    assert not leaked
