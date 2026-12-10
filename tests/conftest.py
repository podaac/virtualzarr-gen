"""Shared test setup: keep every test offline and independent of the developer's AWS login."""

import pytest


@pytest.fixture(autouse=True)
def _offline_environment(monkeypatch):
    # Never pick up a real AWS profile or the instance metadata service.
    for var in ("AWS_PROFILE", "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN"):
        monkeypatch.delenv(var, raising=False)
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-west-2")
    monkeypatch.setenv("AWS_EC2_METADATA_DISABLED", "true")
    # Earthdata credentials must come from a test's own setup, not the environment.
    for var in ("EARTHDATA_TOKEN", "EARTHDATA_USERNAME", "EARTHDATA_PASSWORD", "EARTHDATA_ENV"):
        monkeypatch.delenv(var, raising=False)
