import shutil
import zipfile
from pathlib import Path
from time import time
from typing import IO

from compute_horde.executor_class import MAX_EXECUTOR_TIMEOUT
from compute_horde.job_fingerprint import job_fingerprint
from compute_horde.job_output import output_selection
from compute_horde.protocol_messages import V0InitialJobRequest, V0JobFinishedRequest, V0JobRequest
from compute_horde_core.untrusted_files import (
    UntrustedFileRejected,
    open_directory,
    open_regular_file,
    split_relative_path,
    walk_regular_files,
)
from django.conf import settings
from django.db import IntegrityError, transaction
from django.db.models import Q

from .models import AcceptedJob, JobCacheEntry

CACHE_DIR = settings.MINER_CACHE_ROOT / "outputs"
RESPONSE_FIELDS = {"docker_process_stdout", "docker_process_stderr", "artifacts"}


def directory(entry: JobCacheEntry) -> Path:
    return CACHE_DIR / entry.id.hex


def manifest(path: Path) -> dict[str, list[int]]:
    files = {}
    with open_directory(path) as root:
        for name in walk_regular_files(root):
            with open_regular_file(root, name) as file:
                files[name] = [file.stat.st_size, file.stat.st_ctime_ns]
    return files


def response_for(entry: JobCacheEntry, job_uuid: str) -> V0JobFinishedRequest:
    if not isinstance(entry.response, dict) or entry.response.keys() != RESPONSE_FIELDS:
        raise ValueError("Incomplete job response")
    return V0JobFinishedRequest(job_uuid=job_uuid, **entry.response)


def files_intact(entry: JobCacheEntry) -> bool:
    if entry.completed is None or not isinstance(entry.files, dict):
        return False
    try:
        files = manifest(directory(entry)) if entry.files or directory(entry).exists() else {}
        return files == entry.files and sum(size for size, _ in files.values()) == entry.size
    except (OSError, UntrustedFileRejected, ValueError):
        return False


def intact(entry: JobCacheEntry) -> bool:
    try:
        response_for(entry, "")
    except ValueError:
        return False
    return files_intact(entry)


@transaction.atomic
def pin(job: AcceptedJob, fingerprint: str) -> bool:
    entry = JobCacheEntry.objects.select_for_update().filter(fingerprint=fingerprint).first()
    if entry is None:
        return False
    if entry.expires <= time() or not intact(entry):
        # Keep the old directory available to jobs that already committed to it.
        entry.fingerprint = None
        entry.expires = time()
        entry.save(update_fields=["fingerprint", "expires"])
        return False

    job.cached_result_id = entry.id
    job.status = AcceptedJob.Status.WAITING_FOR_PAYLOAD
    job.save()
    return True


def matches(job: AcceptedJob, request: V0JobRequest) -> bool:
    initial = V0InitialJobRequest.model_validate(job.initial_job_details)
    return bool(
        initial.job_fingerprint and initial.job_fingerprint == job_fingerprint(initial, request)
    )


def prepare(job: AcceptedJob, request: V0JobRequest) -> None:
    if matches(job, request):
        JobCacheEntry.objects.create(
            source=job,
            expires=time() + MAX_EXECUTOR_TIMEOUT,
            files={} if request.output_upload is None else None,
        )


def remove(entry: JobCacheEntry) -> None:
    path = directory(entry)
    entry.delete()
    transaction.on_commit(lambda: shutil.rmtree(path, ignore_errors=True))


@transaction.atomic
def discard(job: AcceptedJob) -> None:
    entry = (
        JobCacheEntry.objects.select_for_update()
        .filter(Q(completed__isnull=True) | Q(files__isnull=True), source=job, fingerprint=None)
        .first()
    )
    if entry:
        remove(entry)


def _publish(entry: JobCacheEntry, job: AcceptedJob) -> None:
    if entry.completed is None or entry.files is None:
        entry.save()
        return
    if entry.expires <= time() or not intact(entry):
        remove(entry)
        return
    entry.fingerprint = job.initial_job_details["job_fingerprint"]
    try:
        with transaction.atomic():
            entry.save()
    except IntegrityError:
        # The unique fingerprint belongs to the first successful attempt.
        remove(entry)


@transaction.atomic
def complete(job: AcceptedJob, msg: V0JobFinishedRequest) -> None:
    completed = time()
    entry = JobCacheEntry.objects.select_for_update().filter(source=job, fingerprint=None).first()
    if entry is None or entry.completed is not None:
        return
    if msg.job_uuid != str(job.job_uuid):
        remove(entry)
        return
    entry.completed = completed
    entry.expires = completed + settings.MINER_JOB_CACHE_TTL_SECONDS
    entry.response = msg.model_dump(include=RESPONSE_FIELDS)
    _publish(entry, job)


def _extract(archive: zipfile.ZipFile, path: Path, request: V0JobRequest) -> None:
    selection = output_selection(request.output_upload)
    names = set(archive.namelist())
    required = set(selection.paths)
    if not required <= names or (not selection.archive and names != required):
        raise ValueError("Unexpected output selection")
    total = 0
    for info in archive.infolist():
        total += info.file_size
        if total > settings.MINER_CACHE_MAX_BYTES or info.compress_type != zipfile.ZIP_STORED:
            raise ValueError("Invalid cache transfer")
        target = path.joinpath(*split_relative_path(info.filename))
        target.parent.mkdir(parents=True, exist_ok=True)
        with archive.open(info) as source, target.open("xb") as dest:
            shutil.copyfileobj(source, dest)


def receive(job: AcceptedJob, upload: IO[bytes]) -> bool:
    attempt = JobCacheEntry.objects.filter(source=job, files__isnull=True).first()
    if attempt is None:
        return False
    path = directory(attempt)
    try:
        path.mkdir(parents=True)
    except FileExistsError:
        return False

    # Don't hold up the executor's completion message while writing a large copy.
    with zipfile.ZipFile(upload) as archive:
        _extract(archive, path, V0JobRequest.model_validate(job.full_job_details))
        files = manifest(path)
        if files.keys() != set(archive.namelist()):
            raise ValueError("Incomplete output transfer")
    with transaction.atomic():
        entry = JobCacheEntry.objects.select_for_update().filter(pk=attempt.pk).first()
        if entry is None:
            shutil.rmtree(path, ignore_errors=True)
            return False
        entry.files = files
        entry.size = sum(size for size, _ in files.values())
        _publish(entry, job)
    return True
