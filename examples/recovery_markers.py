"""Explicit pytest demo. The negative control is expected to fail."""
import pytest

from examples.recovery_testing import example


@pytest.mark.recovery(example())
def test_daily():
    pass


@pytest.mark.recovery(example("csv", "append"))
def test_negative_control():
    pass


def test_ordinary():
    assert 2 + 2 == 4
