"""Load explicitly with pytest -p remediator.pytest_recovery."""
import pytest

from .recovery_testing import check_recovery


def pytest_configure(config):
    config.addinivalue_line(
        "markers", "recovery(adapter, timeout=10): exercise a synthetic test adapter"
    )


@pytest.hookimpl(tryfirst=True)
def pytest_runtest_call(item):
    for marker in item.iter_markers("recovery"):
        report = check_recovery(*marker.args, **marker.kwargs)
        if not report.passed:
            pytest.fail(report.diagnostics(), pytrace=False)
