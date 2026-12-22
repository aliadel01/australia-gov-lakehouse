"""
Fixtures for the registry integration test.

1. minio: start MinIO in Docker, set the S3 env vars, create the bucket.
2. spark: the job's own Spark session, kept alive between runs.
3. fake_api: the fake HTTP API.
4. registry: the job module, using the fake API and a temporary folder.
"""

import secrets
import time

import boto3
import pytest
import requests
from testcontainers.core.container import DockerContainer

from fake_api import FakeAPI
from src.agor.jobs import run_registry


MINIO_IMAGE = "cgr.dev/chainguard/minio:latest"


def wait_for_minio(endpoint: str, timeout: int = 30) -> None:
    """Wait until the MinIO health check answers, or raise TimeoutError."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            if requests.get(f"{endpoint}/minio/health/live", timeout=2).ok:
                return
        except requests.RequestException:
            pass
        time.sleep(0.5)
    raise TimeoutError(f"MinIO did not start in {timeout}s: {endpoint}")


@pytest.fixture
def minio(monkeypatch):
    """
    Run a fresh MinIO for one test.

    1. Start the container with a random password.
    2. Point the job to it with the S3 env vars.
    3. Create the bucket.
    """
    user, password = "test-user", secrets.token_hex(16)
    container = (
        DockerContainer(MINIO_IMAGE)
        .with_env("MINIO_ROOT_USER", user)
        .with_env("MINIO_ROOT_PASSWORD", password)
        .with_command("server /tmp/data")
        .with_exposed_ports(9000)
    )
    with container:
        host = container.get_container_host_ip()
        endpoint = f"http://{host}:{container.get_exposed_port(9000)}"
        wait_for_minio(endpoint)

        monkeypatch.setenv("S3_ENDPOINT", endpoint)
        monkeypatch.setenv("S3_ACCESS_KEY", user)
        monkeypatch.setenv("S3_SECRET_KEY", password)
        boto3.client(
            "s3",
            endpoint_url=endpoint,
            aws_access_key_id=user,
            aws_secret_access_key=password,
            region_name="us-east-1",
        ).create_bucket(Bucket=run_registry.BUCKET)
        yield


@pytest.fixture
def spark(minio):
    """Spark session of the job. main() must not stop it between runs."""
    session = run_registry.get_spark()
    real_stop = session.stop
    session.stop = lambda: None
    yield session
    real_stop()


@pytest.fixture
def fake_api():
    """Start the fake API and stop it after the test."""
    api = FakeAPI()
    api.start()
    yield api
    api.stop()


@pytest.fixture
def registry(monkeypatch, tmp_path, fake_api):
    """The job module, pointed to the fake API and a temporary folder."""
    monkeypatch.setattr(run_registry, "API_URL", fake_api.list_url)
    monkeypatch.setattr(run_registry, "TEMP_DIR", tmp_path)
    return run_registry
