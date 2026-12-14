import io
import json
import threading
import time
import zipfile
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from datetime import timedelta
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest
from asgiref.sync import async_to_sync, sync_to_async
from channels.testing import WebsocketCommunicator
from compute_horde.executor_class import MAX_EXECUTOR_TIMEOUT
from compute_horde.job_fingerprint import job_fingerprint
from compute_horde.miner_client.organic import OrganicMinerClient
from compute_horde.protocol_consts import JobFailureReason, JobStage
from compute_horde.protocol_messages import (
    V0AcceptJobRequest,
    V0ExecutionDoneRequest,
    V0ExecutorReadyRequest,
    V0JobFailedRequest,
    V0JobFinishedRequest,
    V0VolumesReadyRequest,
)
from compute_horde.receipts.models import JobAcceptedReceipt, JobFinishedReceipt, JobStartedReceipt
from compute_horde_core.output_upload import (
    HttpOutputVolumeResponse,
    MultiUpload,
    OutputUploadFailed,
    SingleFilePutUpload,
    ZipAndHttpPutUpload,
)
from compute_horde_executor.executor.miner_cache import cache_outputs
from django.db import connections
from django.urls import reverse
from freezegun import freeze_time

from compute_horde_miner import asgi
from compute_horde_miner.miner import input_cache, job_cache
from compute_horde_miner.miner.executor_manager.base import AllExecutorsBusy
from compute_horde_miner.miner.executor_manager.current import executor_manager
from compute_horde_miner.miner.input_cache_auth import issue_cache_token, issue_output_cache_token
from compute_horde_miner.miner.miner_consumer.executor_interface import MinerExecutorConsumer
from compute_horde_miner.miner.models import AcceptedJob, InputCacheFile, JobCacheEntry, Validator
from compute_horde_miner.miner.tests.validator import (
    MANIFEST_MESSAGE,
    authenticate,
    fake_validator,
    initial_job_request,
    job_request,
    miner_hotkey,
    validator_hotkey,
    validator_keypair,
    wait_until,
)

pytestmark = pytest.mark.django_db(transaction=True)


@pytest.fixture(autouse=True)
def cache_dirs(tmp_path, monkeypatch):
    monkeypatch.setattr(job_cache, "CACHE_DIR", tmp_path / "outputs")
    monkeypatch.setattr(input_cache, "CACHE_DIR", tmp_path / "inputs")


@pytest.fixture
def validator():
    return Validator.objects.create(public_key=validator_hotkey(), active=True)


@pytest.fixture
def manager(monkeypatch):
    reserve = AsyncMock()
    wait = AsyncMock()
    monkeypatch.setattr(executor_manager, "reserve_executor_class", reserve)
    monkeypatch.setattr(executor_manager, "wait_for_executor_reservation", wait)
    return reserve, wait


def requests(upload=None):
    job_id = str(uuid4())
    full = job_request(job_id, docker_image="image", volume=None, output_upload=upload)
    initial = initial_job_request(job_id, docker_image=full.docker_image)
    initial.job_fingerprint = job_fingerprint(initial, full)
    return initial.signed(validator_keypair()), full


def result(job_id, stdout="stdout"):
    return V0JobFinishedRequest(
        job_uuid=job_id,
        docker_process_stdout=stdout,
        docker_process_stderr="stderr",
        artifacts={"/artifacts/info": "YQ=="},
        upload_results={"old": "response"},
    )


def attempt(validator, output=None):
    initial, full = requests(output)
    job = AcceptedJob.objects.create(
        validator=validator,
        job_uuid=initial.job_uuid,
        executor_token=uuid4().hex,
        initial_job_details=initial.model_dump(),
        full_job_details=full.model_dump(),
        status=AcceptedJob.Status.RUNNING,
    )
    job_cache.prepare(job, full)
    return job


def packed(files):
    stream = io.BytesIO()
    with zipfile.ZipFile(stream, "w") as archive:
        for name, content in files.items():
            archive.writestr(name, content)
    stream.seek(0)
    return stream


async def expect(channel, *messages):
    assert [await channel.receive_json_from(timeout=3) for _ in messages] == [
        msg.model_dump(mode="json") for msg in messages
    ]


@asynccontextmanager
async def accepted(initial):
    async with fake_validator() as channel:
        await authenticate(channel)
        assert await channel.receive_json_from() == MANIFEST_MESSAGE
        await channel.send_to(initial.model_dump_json())
        await expect(channel, V0AcceptJobRequest(job_uuid=initial.job_uuid))
        yield channel


@pytest.mark.asyncio
@pytest.mark.parametrize("outputs_first", [False, True])
async def test_miss_then_replay(
    validator, manager, live_server, tmp_path, settings, monkeypatch, outputs_first
):
    def upload(destination):
        return MultiUpload(
            uploads=[SingleFilePutUpload(relative_path="dir/one", url=destination + "/one")],
            system_output=ZipAndHttpPutUpload(url=destination + "/rest"),
        )

    initial, full = requests(upload("https://old"))
    done = result(full.job_uuid)
    output = tmp_path / "output"
    (output / "dir").mkdir(parents=True)
    (output / "dir/one").write_bytes(b"selected")
    (output / "two").write_bytes(b"remaining")
    (output / "link").symlink_to(output / "two")
    async with accepted(initial) as channel:
        source = await AcceptedJob.objects.aget(job_uuid=full.job_uuid)
        token = await issue_output_cache_token(source.executor_token)
        executor = WebsocketCommunicator(
            asgi.application, f"v0.1/executor_interface/{source.executor_token}"
        )
        await executor.connect()
        await expect(executor, initial)
        ready = V0ExecutorReadyRequest(job_uuid=full.job_uuid)
        await executor.send_to(ready.model_dump_json())
        await expect(channel, ready)
        await channel.send_to(full.model_dump_json())
        await expect(executor, full)
        for msg in [
            V0VolumesReadyRequest(job_uuid=full.job_uuid),
            V0ExecutionDoneRequest(job_uuid=full.job_uuid),
        ]:
            await executor.send_to(msg.model_dump_json())
            await expect(channel, msg)

        async def finish():
            await executor.send_to(done.model_dump_json())
            await expect(channel, done)

        async def transfer():
            await cache_outputs(
                live_server.url.replace("http:", "ws:"), token, output, full.output_upload
            )

        first, second = (transfer, finish) if outputs_first else (finish, transfer)
        await first()
        assert not await JobCacheEntry.objects.filter(fingerprint=initial.job_fingerprint).aexists()
        await second()
        await executor.disconnect()

    entry = await JobCacheEntry.objects.aget()
    assert (entry.fingerprint, set(entry.files), entry.size) == (
        initial.job_fingerprint,
        {"dir/one", "two"},
        17,
    )
    assert entry.expires - entry.completed == 14400
    destinations = {}

    async def put(fp, size, url, headers=None):
        destinations[url] = fp.read()
        return HttpOutputVolumeResponse(headers={}, body=url)

    monkeypatch.setattr("compute_horde_core.output_upload._uploader.upload_put", put)
    initial, full = requests(upload("https://new"))
    job_id = full.job_uuid
    client = OrganicMinerClient(
        miner_hotkey=miner_hotkey(),
        miner_address="localhost",
        miner_port=8000,
        job_uuid=job_id,
        my_keypair=validator_keypair(),
    )
    async with accepted(initial) as channel:
        await expect(channel, V0ExecutorReadyRequest(job_uuid=job_id))
        started = time.time()
        await channel.send_to(
            client.generate_job_accepted_receipt_message(started, 5).model_dump_json()
        )
        settings.MINER_CACHE_MAX_BYTES = 0
        await sync_to_async(input_cache.sweep)()
        await channel.send_to(full.model_dump_json())
        expected = done.model_copy(
            update={
                "job_uuid": job_id,
                "upload_results": {
                    name: json.dumps({"headers": {}, "body": "https://new/" + suffix})
                    for name, suffix in [("dir/one", "one"), ("system_output", "rest")]
                },
            }
        )
        await expect(
            channel,
            V0VolumesReadyRequest(job_uuid=job_id),
            V0ExecutionDoneRequest(job_uuid=job_id),
            expected,
        )
        await channel.send_to(
            client.generate_job_finished_receipt_message(started, 0.1, 1, []).model_dump_json()
        )
        await wait_until(JobFinishedReceipt.objects.filter(job_uuid=job_id).aexists)

    receipts = [
        (await model.objects.aget(job_uuid=job_id)).to_receipt()
        for model in [JobStartedReceipt, JobAcceptedReceipt, JobFinishedReceipt]
    ]
    assert [(r.verify_validator_signature(), r.verify_miner_signature()) for r in receipts] == [
        (True, True)
    ] * 3
    assert [mock.await_count for mock in manager] == [1, 1]
    with zipfile.ZipFile(io.BytesIO(destinations["https://new/rest"])) as archive:
        assert (
            destinations["https://new/one"],
            {name: archive.read(name) for name in archive.namelist()},
        ) == (b"selected", {"two": b"remaining"})
    await sync_to_async(input_cache.sweep)()
    assert (await JobCacheEntry.objects.acount(), list(job_cache.CACHE_DIR.iterdir())) == (0, [])


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["no_upload", "mismatch", "upload_failure"])
async def test_committed_hit_never_reserves(validator, manager, mode, monkeypatch):
    output = ZipAndHttpPutUpload(url="https://target") if mode == "upload_failure" else None
    source = await sync_to_async(attempt)(validator, output)
    if output:
        await sync_to_async(job_cache.receive)(source, packed({"file": b"data"}))
    await sync_to_async(job_cache.complete)(source, result(source.job_uuid))
    initial, full = requests(output)
    job_id = full.job_uuid
    uploader = AsyncMock()
    uploader.upload.side_effect = OutputUploadFailed("failed")
    monkeypatch.setattr(
        "compute_horde_core.output_upload.OutputUploader.for_upload_output", lambda spec: uploader
    )
    async with accepted(initial) as channel:
        await expect(channel, V0ExecutorReadyRequest(job_uuid=job_id))
        if mode == "mismatch":
            full.docker_run_cmd.append("changed")
        await channel.send_to(full.signed(validator_keypair()).model_dump_json())
        if mode != "mismatch":
            await expect(
                channel,
                V0VolumesReadyRequest(job_uuid=job_id),
                V0ExecutionDoneRequest(job_uuid=job_id),
            )
        if mode == "no_upload":
            await expect(channel, result(job_id).model_copy(update={"upload_results": {}}))
        else:
            failure = V0JobFailedRequest.model_validate(await channel.receive_json_from())
            assert (failure.job_uuid, failure.stage, failure.reason) == (
                job_id,
                JobStage.RESULT_UPLOAD if output else JobStage.UNKNOWN,
                JobFailureReason.UPLOAD_FAILED if output else JobFailureReason.UNKNOWN,
            )
    assert [mock.await_count for mock in (*manager, uploader.upload)] == [0, 0, int(bool(output))]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "state", ["expired", "missing", "edited", "incomplete", "streaming", "legacy"]
)
async def test_invalid_or_ineligible_goes_through_busy(validator, manager, state):
    upload = SingleFilePutUpload(relative_path="one", url="https://old")
    source = await sync_to_async(attempt)(validator, upload)
    await sync_to_async(job_cache.receive)(source, packed({"one": b"content"}))
    await sync_to_async(job_cache.complete)(source, result(source.job_uuid))
    entry = await JobCacheEntry.objects.aget()
    initial, _ = requests(upload)
    match state:
        case "expired":
            await JobCacheEntry.objects.aupdate(expires=time.time() - 1)
        case "missing":
            (job_cache.directory(entry) / "one").unlink()
        case "edited":
            (job_cache.directory(entry) / "one").write_bytes(b"changed")
        case "incomplete":
            await JobCacheEntry.objects.aupdate(response=None)
        case "streaming":
            initial = initial_job_request(
                initial.job_uuid,
                docker_image="image",
                job_fingerprint=initial.job_fingerprint,
                streaming_details={"public_key": "key"},
            )
        case "legacy":
            initial.job_fingerprint = None
    for method in manager:
        method.side_effect = AllExecutorsBusy()
    async with fake_validator() as channel:
        await authenticate(channel)
        assert await channel.receive_json_from() == MANIFEST_MESSAGE
        await channel.send_to(initial.signed(validator_keypair()).model_dump_json())
        response = await channel.receive_json_from()
        assert (response["message_type"], response["reason"]) == ("V0DeclineJobRequest", "busy")
    job = await AcceptedJob.objects.aget(job_uuid=initial.job_uuid)
    if state in ("streaming", "legacy"):
        assert await issue_output_cache_token(job.executor_token) is None


def test_overlapping_attempts_publish_one_complete_copy(validator):
    output = SingleFilePutUpload(relative_path="one", url="https://one")
    jobs = [attempt(validator, output) for _ in range(2)]
    for job in jobs:
        assert job_cache.receive(job, packed({"one": job.job_uuid.encode()}))
    assert not JobCacheEntry.objects.filter(fingerprint=jobs[0].job_fingerprint).exists()
    ready = threading.Barrier(2)

    def complete(job):
        try:
            ready.wait(timeout=5)
            job_cache.complete(job, result(job.job_uuid, job.job_uuid))
        finally:
            connections.close_all()

    with ThreadPoolExecutor(2) as pool:
        list(pool.map(complete, jobs))
    winner = JobCacheEntry.objects.get()
    assert (
        winner.fingerprint,
        winner.response["docker_process_stdout"],
        (job_cache.directory(winner) / "one").read_text(),
        list(job_cache.CACHE_DIR.iterdir()),
    ) == (
        jobs[0].job_fingerprint,
        str(winner.source.job_uuid),
        str(winner.source.job_uuid),
        [job_cache.directory(winner)],
    )


def test_staging_rejects_bad_tokens_and_incomplete_selection(client, validator):
    output = SingleFilePutUpload(relative_path="one", url="https://one")
    job = attempt(validator, output)
    endpoint = reverse("output-cache")

    def send(token, files):
        return client.post(
            endpoint, {"outputs": packed(files)}, HTTP_AUTHORIZATION=f"Bearer {token}"
        ).status_code

    issue = async_to_sync(issue_output_cache_token)
    with freeze_time("2026-01-01") as clock:
        expired = issue(job.executor_token)
        clock.tick(timedelta(seconds=MAX_EXECUTOR_TIMEOUT + 1))
        assert [send(token, {}) for token in ("bad", expired, issue_cache_token())] == [401] * 3
    assert send(issue(job.executor_token), {"other": b"wrong"}) == 400
    job_cache.complete(job, result(job.job_uuid))
    assert JobCacheEntry.objects.count() == 0


def test_expiry_from_completion_and_combined_budget(settings, validator):
    settings.MINER_JOB_CACHE_TTL_SECONDS = 30
    settings.MINER_CACHE_MAX_BYTES = 5
    with freeze_time("2026-01-01") as clock:
        job = attempt(validator, ZipAndHttpPutUpload(url="https://files"))
        clock.tick(15)
        job_cache.complete(job, result(job.job_uuid))
        clock.tick(10)
        job_cache.receive(job, packed({"one": b"123"}))
        entry = JobCacheEntry.objects.get()
        assert (entry.completed, entry.expires) == (time.time() - 10, time.time() + 20)
        input_cache.CACHE_DIR.mkdir()
        file, _, _ = input_cache.reserve("key", 5)
        path = input_cache.file_path(file)
        path.write_bytes(b"abc")
        InputCacheFile.objects.update(
            state=InputCacheFile.State.READY,
            pending={},
            expires=time.time() + 5,
            size=3,
            ctime_ns=path.stat().st_ctime_ns,
        )
        input_cache.sweep()
        assert (path.exists(), job_cache.directory(entry).exists()) == (False, True)
        clock.tick(20)
        input_cache.sweep()
        assert (JobCacheEntry.objects.count(), job_cache.directory(entry).exists()) == (0, False)


@pytest.mark.asyncio
@pytest.mark.parametrize("outcome", ["failed", "cache_error", "no_transfer"])
async def test_unsuccessful_cache_staging_does_not_change_job_response(
    validator, monkeypatch, outcome
):
    output = ZipAndHttpPutUpload(url="https://target")
    source = await sync_to_async(attempt)(validator, output)
    consumer = MinerExecutorConsumer()
    consumer._maybe_job = source
    consumer.executor_token = source.executor_token
    consumer.send_executor_finished = AsyncMock()
    consumer.send_job_failed = AsyncMock()

    if outcome != "no_transfer":
        await sync_to_async(job_cache.receive)(source, packed({"file": b"data"}))
    if outcome == "failed":
        failure = V0JobFailedRequest(
            job_uuid=source.job_uuid, reason=JobFailureReason.UPLOAD_FAILED
        )
        await consumer.handle(failure)
        consumer.send_job_failed.assert_awaited_once_with(source.executor_token, failure)
    else:
        if outcome == "cache_error":
            monkeypatch.setattr(job_cache, "complete", Mock(side_effect=OSError("disk full")))
        done = result(source.job_uuid)
        await consumer.handle(done)
        consumer.send_executor_finished.assert_awaited_once_with(source.executor_token, done)
    await consumer.disconnect(1000)
    assert (await JobCacheEntry.objects.acount(), list(job_cache.CACHE_DIR.glob("*"))) == (0, [])


def test_expired_result_can_be_replaced_during_a_pinned_replay(validator, settings):
    settings.MINER_JOB_CACHE_TTL_SECONDS = 10
    output = SingleFilePutUpload(relative_path="one", url="https://target")
    other = Validator.objects.create(public_key="other", active=True)

    def publication(value):
        source = attempt(validator, output)
        job_cache.receive(source, packed({"one": value}))
        job_cache.complete(source, result(source.job_uuid))
        return JobCacheEntry.objects.get(fingerprint=source.job_fingerprint)

    def replay():
        initial, _ = requests(output)
        return AcceptedJob(
            validator=other,
            job_uuid=initial.job_uuid,
            initial_job_details=initial.model_dump(),
            executor_token=uuid4().hex,
        )

    with freeze_time("2026-01-01") as clock:
        original = publication(b"first")
        clock.tick(9)
        hit = replay()
        assert job_cache.pin(hit, original.fingerprint)
        clock.tick(1)
        assert not job_cache.pin(replay(), original.fingerprint)
        replacement = publication(b"second")
        input_cache.sweep()
        assert [
            (job_cache.directory(entry) / "one").read_bytes() for entry in (original, replacement)
        ] == [b"first", b"second"]
        hit.status = AcceptedJob.Status.FINISHED
        hit.save()
        input_cache.sweep()
        assert (JobCacheEntry.objects.get().id, job_cache.directory(original).exists()) == (
            replacement.id,
            False,
        )
