import time
from unittest.mock import Mock

import pytest

from examples.reprocessing.recover import compare, registration
from remediator import dependency_recovery as dr


@pytest.mark.parametrize("day", ["2023-12-15", "2023-12-31"])
def test_single_change(tmp_path, day):
    result = compare(tmp_path.resolve(), {day: 50})
    assert result["calls"] == result["changed"] == 9
    assert ("month", "2023-12") in result["executed"]
    assert ("month", "2024-01") not in result["executed"]
    if day.endswith("31"):
        assert ("week", "2024-01-06") in result["executed"]


def test_cancellation(tmp_path):
    result = compare(tmp_path.resolve(), {"2023-12-15": 50, "2023-12-16": -50})
    assert (result["changed"], result["calls"], result["extra"]) == (4, 11, 7)


@pytest.mark.parametrize("change", ["action", "causes", "requires", "unregistered", "first"])
def test_reject_before_dispatch(tmp_path, monkeypatch, change):
    authorize = Mock()
    monkeypatch.setattr(dr, "_authorize", authorize)
    run = dr.core.RunIdentity("net", "run", 1, "airflow_task")
    args = registration(tmp_path.resolve(), "2023-12-31", time.time()-1, time.time()+60,
                        run, 0 if change == "first" else 1, Mock())
    _, steps, jobs, _ = args
    if change == "unregistered":
        jobs.clear()
    elif change == "action":
        steps[0]["action"] = "recollect"
    elif change in ("causes", "requires"):
        steps[0][change].pop()
    with pytest.raises(ValueError):
        dr.tick(*args)
    authorize.assert_not_called()
    assert not list(tmp_path.iterdir())


def test_no_repeat_after_failed_transform(tmp_path, monkeypatch):
    transform = Mock(side_effect=ValueError("wrong row date"))
    monkeypatch.setattr(dr, "_authorize", lambda *_: (1, None))
    monkeypatch.setattr(dr.rerun_guard, "finish", Mock())
    monkeypatch.setattr(dr, "_alert", Mock())
    day = "2023-12-31"
    run = dr.core.RunIdentity("net", "run", 1, "airflow_task")
    args = registration(tmp_path.resolve(), day, time.time()-1, time.time()+60, run, 1, transform)
    files = args[-1]
    for j in ("orders", "refunds"):
        k = j, day
        dr.publish(k, files[k], b"2023-12-30,50")
        with pytest.raises(FileExistsError):
            dr.publish(k, files[k], b"2023-12-30,50")
    for _ in range(2):
        assert dr.tick(*args)["net", day].state == "held"
    transform.assert_called_once()
    dr._alert.assert_called_once()
    assert not files["net", day].path.exists()


def test_crash_before_notification(tmp_path, monkeypatch):
    alert = Mock(side_effect=SystemExit)
    monkeypatch.setattr(dr, "_alert", alert)
    day = "2023-12-31"
    run = dr.core.RunIdentity("net", "run", 1, "airflow_task")
    args = registration(tmp_path.resolve(), day, time.time()-2, time.time()-1, run, 1, Mock())
    with pytest.raises(SystemExit):
        dr.tick(*args)
    assert dr.tick(*args)["net", day].state == "held"
    alert.assert_called_once()
