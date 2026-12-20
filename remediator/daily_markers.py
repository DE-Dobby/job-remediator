"""Explicit opt-in examples including one negative control."""

import pytest

from remediator.daily_example import example
from remediator.recovery_fixture import example as fixture


@pytest.mark.recovery(example())
def test_daily():
    pass


@pytest.mark.recovery(example(empty=True))
def test_zero():
    pass


@pytest.mark.recovery(fixture("csv", "rewrite"))
def test_negative_control():
    pass
