"""Pytest session configuration for StrandsOps 2.0.

Ensures local unit/simulator tests remain isolated from live AWS `.env` settings
(such as `CLOUD_BACKEND=aws` and `MAX_SCALE_DELTA=3`) and sandboxed jsii cache
restrictions unless a specific test explicitly overrides them via `monkeypatch`.
"""
from __future__ import annotations

import os


def pytest_configure(config) -> None:  # noqa: ARG001
    # Import strandops.agent first if available so any module-level load_dotenv()
    # runs before we enforce safe simulator defaults for the test session.
    try:
        import strandops.agent  # noqa: F401
    except Exception:
        pass

    os.environ["CLOUD_BACKEND"] = "simulator"
    os.environ["MAX_SCALE_DELTA"] = "5"
    os.environ.setdefault("JSII_RUNTIME_PACKAGE_CACHE", "disabled")

    try:
        from strandops.simulator.provider import reset_cloud_provider_cache

        reset_cloud_provider_cache()
    except Exception:
        pass
