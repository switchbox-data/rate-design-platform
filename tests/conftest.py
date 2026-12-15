# Apply CAIRO performance monkey-patches before any test runs.
# This ensures that tests which call cairo.rates_tool.loads.process_building_demand_by_period
# or cairo.rates_tool.system_revenues.run_system_revenues get the patched (vectorized) versions,
# regardless of test execution order or whether the test imports patches directly.
import functools

import pytest

import utils.mid.patches  # noqa: F401


@functools.cache
def _aws_unavailable_reason() -> str | None:
    """Why tests marked ``aws`` cannot reach S3, or None when they can.

    Checks that credentials exist and still work (an expired SSO session has
    credentials that fail on use), so a laptop without a fresh ``just aws`` skips
    these tests instead of failing them.
    """
    import boto3
    from botocore.config import Config

    session = boto3.Session()
    if session.get_credentials() is None:
        return "no AWS credentials found"
    try:
        session.client(
            "sts",
            region_name=session.region_name or "us-west-2",
            config=Config(connect_timeout=5, read_timeout=5, retries={"max_attempts": 1}),
        ).get_caller_identity()
    except Exception as exc:  # expired token, no network, ...
        return f"AWS credentials not usable ({type(exc).__name__}); run `just aws`"
    return None


def pytest_collection_modifyitems(items: list[pytest.Item]) -> None:
    """Skip tests marked ``aws`` when AWS credentials are missing or expired."""
    aws_items = [item for item in items if item.get_closest_marker("aws")]
    if not aws_items:
        return
    reason = _aws_unavailable_reason()
    if reason is not None:
        for item in aws_items:
            item.add_marker(pytest.mark.skip(reason=f"needs AWS: {reason}"))
