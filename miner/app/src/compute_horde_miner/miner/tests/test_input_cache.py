import shutil
import subprocess
import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest.mock import Mock
from uuid import uuid4

import pytest
from asgiref.sync import async_to_sync
from celery.contrib.testing.worker import start_worker
from compute_horde.executor_class import MAX_EXECUTOR_TIMEOUT
from compute_horde_core.volume import SingleFileVolume
from compute_horde_executor.executor import input_cache as executor_cache
from compute_horde_executor.executor.input_cache import InputCache
from compute_horde_executor.executor.job_runner import DefaultJobRunner
from compute_horde_executor.executor.tests.input_cache_helpers import prepare
from django.test import AsyncClient
from django.urls import reverse
from freezegun import freeze_time

from compute_horde_miner.celery import app
from compute_horde_miner.miner import input_cache
from compute_horde_miner.miner.input_cache_auth import issue_cache_token
from compute_horde_miner.miner.models import InputCacheFile
from compute_horde_miner.miner.tasks import sweep_input_cache

pytestmark = pytest.mark.django_db(transaction=True)


@pytest.fixture
def origin():
    requests = []
    started = threading.Event()
    release = threading.Event()

    class Origin(BaseHTTPRequestHandler):
        def do_GET(self):
            requests.append(self.path)
            if self.path == "/slow":
                started.set()
                if not release.wait(15):
                    self.send_error(504)
                    return
            if self.path == "/missing":
                self.send_error(404)
                return
            self.send_response(200)
            self.end_headers()
            self.wfile.write(self.path.encode())

        def log_message(self, *args):
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), Origin) as server:
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}", requests, started, release
        finally:
            release.set()
            server.shutdown()
            thread.join()


@pytest.fixture(autouse=True)
def cache_dir(tmp_path, monkeypatch):
    monkeypatch.setattr(input_cache, "CACHE_DIR", tmp_path / "miner")


@pytest.fixture
def access(client):
    client.defaults["HTTP_AUTHORIZATION"] = f"Bearer {issue_cache_token()}"

    def post(url, key="key", ttl=60):
        return client.post(
            reverse("input-cache"),
            {"url": url, "cache_key": key, "cache_ttl_seconds": ttl},
            content_type="application/json",
        )

    return post


@pytest.fixture
def eager(settings):
    settings.CELERY_TASK_ALWAYS_EAGER = True
    settings.CELERY_BROKER_URL = "memory://"
    settings.CELERY_RESULT_BACKEND = "cache+memory://"


@pytest.fixture
def worker(settings, monkeypatch):
    settings.CELERY_TASK_ALWAYS_EAGER = False
    settings.CELERY_BROKER_CONNECTION_RETRY_ON_STARTUP = True
    monkeypatch.setenv("CELERY_BROKER_URL", "memory://")
    monkeypatch.setenv("CELERY_RESULT_BACKEND", "cache+memory://")
    monkeypatch.setattr(app.log, "setup", Mock())
    with start_worker(app, perform_ping_check=False):
        yield


def body(response):
    assert response.status_code == 200
    return b"".join(response.streaming_content)


def test_two_cold_executors_share_a_fill(
    tmp_path, origin, access, live_server, settings, worker, monkeypatch, client
):
    base, requests, started, release = origin
    settings.MINER_ADDRESS = live_server.url.replace("http://", "ws://")
    settings.MINER_CACHE_TOKEN = issue_cache_token()
    settings.EXECUTOR_TOKEN = "test"
    settings.VOLUME_MAX_SIZE_BYTES = 100
    settings.MINER_CACHE_MAX_BYTES = 1
    clock = Mock(return_value=100)
    monkeypatch.setattr(input_cache, "time", clock)
    executor_clock = Mock(return_value=105)
    monkeypatch.setattr(executor_cache, "time", executor_clock)

    two_waiters = threading.Event()
    reserve = input_cache.reserve

    def counted(*args):
        entry, created, delivery = reserve(*args)
        if len(entry.pending) == 2:
            two_waiters.set()
        return entry, created, delivery

    calls = Mock(side_effect=counted)
    monkeypatch.setattr(input_cache, "reserve", calls)
    volume = SingleFileVolume(
        url=base + "/slow", relative_path="nested/data", cache_key="Ä/../key", cache_ttl_seconds=10
    )

    docker_available = (
        shutil.which("docker")
        and subprocess.run(["docker", "info"], capture_output=True).returncode == 0
    )

    @async_to_sync
    async def read_workload(job):
        job.job_container_name = f"cache-test-{uuid4()}"
        job.full_job_request.docker_run_cmd = ["cat", "/volume/nested/data"]
        async with job.start_job():
            pass
        assert job.execution_result.return_code == 0
        return job.execution_result.stdout.encode()

    def download(host, item=volume):
        job = DefaultJobRunner()
        try:
            job.volume_mount_dir.mkdir()
            job.input_cache = InputCache(100, tmp_path / host)
            prepare(job, [item.model_dump()], validator=host)
            target = job.volume_mount_dir / item.relative_path
            if item.cache_ttl_seconds:
                assert target.is_file()
                if docker_available and host in ("A", "B"):
                    return read_workload(job)
                return job.input_cache.mounts[item.relative_path].read_bytes()
            return target.read_bytes()
        finally:
            shutil.rmtree(job.temp_dir)

    plain = SingleFileVolume(url=base + "/plain", relative_path="plain")
    assert (download("A", plain), calls.call_count, requests) == (b"/plain", 0, ["/plain"])
    with ThreadPoolExecutor(2) as pool:
        first = pool.submit(download, "A")
        try:
            assert started.wait(10)
            second = pool.submit(download, "B", volume.model_copy(update={"url": base + "/alias"}))
            assert two_waiters.wait(5)
            entry = InputCacheFile.objects.get()
            poll = client.get(reverse("input-cache-file", args=[entry.id]))
            assert (poll.status_code, poll["Retry-After"], requests) == (
                202,
                "1",
                ["/plain", "/slow"],
            )
            sweep_input_cache()
            clock.return_value = 103
        finally:
            release.set()
        assert [first.result(10), second.result(10)] == [b"/slow", b"/slow"]
    entry.refresh_from_db()
    assert (entry.completed, entry.expires, entry.pending) == (103, 113, {})
    clock.return_value = 112
    executor_clock.return_value = 112
    assert (download("C"), calls.call_count, requests) == (b"/slow", 3, ["/plain", "/slow"])
    clock.return_value = 113
    executor_clock.return_value = 121
    assert (download("C"), calls.call_count, requests) == (b"/slow", 3, ["/plain", "/slow"])
    executor_clock.return_value = 122
    assert (download("C"), calls.call_count, requests) == (
        b"/slow",
        4,
        ["/plain", "/slow", "/slow"],
    )


@pytest.mark.parametrize("token_kind", ["invalid", "expired"])
def test_authentication_before_database_access(client, django_assert_num_queries, token_kind):
    with freeze_time("2025-01-01") as clock:
        token = issue_cache_token() if token_kind == "expired" else "invalid"
        clock.tick(timedelta(seconds=MAX_EXECUTOR_TIMEOUT + 1))
        client.defaults["HTTP_AUTHORIZATION"] = f"Bearer {token}"
        with django_assert_num_queries(0):
            post = client.post(reverse("input-cache"))
            get = client.get(reverse("input-cache-file", args=[uuid4()]))
        assert (post.status_code, get.status_code) == (401, 401)


@pytest.mark.parametrize(("stored", "requested"), [(10, 100), (100, 10)])
def test_freshness_failed_retry_and_deleted_file(
    origin, access, eager, client, monkeypatch, stored, requested
):
    base, requests, *_ = origin
    clock = Mock(return_value=100)
    monkeypatch.setattr(input_cache, "time", clock)
    first = access(base + "/a", ttl=stored)
    clock.return_value = 109
    hit = access(base + "/alias", ttl=requested)
    assert (first.status_code, hit.status_code, hit["Location"].partition("?")[0]) == (
        202,
        303,
        first["Location"].partition("?")[0],
    )
    clock.return_value = 110
    failure = access(base + "/missing", ttl=requested)
    assert client.get(failure["Location"]).status_code == 424
    # A shorter requested TTL can start a refresh while earlier callers still need the old file.
    sweep_input_cache()
    assert body(client.get(hit["Location"])) == b"/a"
    retry = access(base + "/b")
    assert body(client.get(retry["Location"])) == b"/b"
    shutil.rmtree(input_cache.CACHE_DIR)
    refill = access(base + "/c")
    assert (refill.status_code, body(client.get(refill["Location"])), requests) == (
        202,
        b"/c",
        ["/a", "/missing", "/b", "/c"],
    )
    entry = InputCacheFile.objects.get(digest__isnull=False)
    input_cache.file_path(entry).write_bytes(b"edited")
    assert body(client.get(access(base + "/d")["Location"])) == b"/d"


def test_scheduled_eviction_and_pending_delivery(
    origin, access, eager, client, settings, monkeypatch
):
    base, *_ = origin
    now = Mock(return_value=100)
    monkeypatch.setattr(input_cache, "time", now)
    schedule = settings.CELERY_BEAT_SCHEDULE["sweep_input_cache"]
    assert (schedule["schedule"], schedule["task"]) == (
        timedelta(minutes=5),
        sweep_input_cache.name,
    )
    settings.MINER_CACHE_MAX_BYTES = 5
    for name, ttl in [("a", 200), ("b", 50), ("c", 1), ("d", 300), ("e", 100)]:
        response = access(base + "/" + name, name, ttl)
        assert body(client.get(response["Location"])) == ("/" + name).encode()
    input_cache.file_path(InputCacheFile.objects.get(expires=400)).unlink()
    now.return_value = 101
    sweep_input_cache()
    assert sorted(InputCacheFile.objects.values_list("expires", flat=True)) == [200, 300]
    assert sorted(path.read_bytes() for path in input_cache.CACHE_DIR.iterdir()) == [b"/a", b"/e"]

    first = access(base + "/oversized", "large")
    second = access(base + "/alias", "large")
    sweep_input_cache()
    first_get = client.get(first["Location"])
    assert body(client.get(first["Location"])) == b"/oversized"
    sweep_input_cache()
    second_get = client.get(second["Location"])
    sweep_input_cache()
    assert (InputCacheFile.objects.count(), body(first_get), body(second_get)) == (
        0,
        b"/oversized",
        b"/oversized",
    )


def test_abandoned_delivery_expires(origin, access, eager, settings, monkeypatch):
    base, *_ = origin
    settings.MINER_CACHE_MAX_BYTES = 0
    now = Mock(return_value=100)
    monkeypatch.setattr(input_cache, "time", now)
    assert access(base + "/abandoned").status_code == 202
    sweep_input_cache()
    assert [path.read_bytes() for path in input_cache.CACHE_DIR.iterdir()] == [b"/abandoned"]
    now.return_value += MAX_EXECUTOR_TIMEOUT
    sweep_input_cache()
    assert (list(input_cache.CACHE_DIR.iterdir()), InputCacheFile.objects.count()) == ([], 0)


def test_asgi_file_stream(origin, access, eager):
    base, *_ = origin
    location = access(base + "/data")["Location"]

    async def get():
        response = await AsyncClient().get(
            location, headers={"Authorization": f"Bearer {issue_cache_token()}"}
        )
        return response.is_async, b"".join([chunk async for chunk in response.streaming_content])

    assert async_to_sync(get)() == (True, b"/data")
