import logging
import os
from datetime import timedelta
from pathlib import Path
from time import time
from uuid import uuid4

import httpx
from compute_horde.executor_class import MAX_EXECUTOR_TIMEOUT
from compute_horde_core.input_cache import expires_at, is_fresh, key_digest
from django.conf import settings
from django.db import transaction
from django.utils import timezone

from . import job_cache
from .models import AcceptedJob, InputCacheFile, JobCacheEntry

logger = logging.getLogger(__name__)

CACHE_DIR = settings.MINER_CACHE_ROOT / "inputs"
PREPARING = (InputCacheFile.State.QUEUED, InputCacheFile.State.FILLING)


def file_path(entry: InputCacheFile) -> Path:
    path = CACHE_DIR / entry.id.hex
    if entry.state == InputCacheFile.State.READY and not path.exists():
        # Older generations stay at the cache root until they expire.
        legacy = CACHE_DIR.parent / entry.id.hex
        if legacy.exists():
            return legacy
    return path


def intact(entry: InputCacheFile) -> bool:
    try:
        return file_path(entry).lstat().st_ctime_ns == entry.ctime_ns
    except FileNotFoundError:
        return False


def preparing(entry: InputCacheFile) -> bool:
    return entry.state in PREPARING and time() < entry.state_since + MAX_EXECUTOR_TIMEOUT


@transaction.atomic
def reserve(key: str, ttl: int) -> tuple[InputCacheFile, bool, str]:
    digest = key_digest(key)
    entries = InputCacheFile.objects.select_for_update()
    entry, created = entries.get_or_create(digest=digest, defaults={"state_since": time})
    now = time()
    if not created and not preparing(entry):
        fresh = (
            entry.state == InputCacheFile.State.READY
            and entry.expires is not None
            and entry.completed is not None
            and is_fresh(entry.completed, entry.expires, ttl, now)
            and intact(entry)
        )
        if not fresh:
            entry.digest = None
            entry.save(update_fields=["digest"])
            entry = InputCacheFile.objects.create(digest=digest, state_since=now)
            created = True

    delivery = uuid4().hex
    entry.pending = {key: deadline for key, deadline in entry.pending.items() if now < deadline}
    entry.pending[delivery] = now + MAX_EXECUTOR_TIMEOUT
    entry.save(update_fields=["pending"])
    return entry, created, delivery


def fill(entry_id: str, url: str, ttl: int) -> None:
    with transaction.atomic():
        entry = InputCacheFile.objects.select_for_update().filter(pk=entry_id).first()
        if (
            entry is None
            or entry.digest is None
            or entry.state != InputCacheFile.State.QUEUED
            or not preparing(entry)
        ):
            return
        entry.state = InputCacheFile.State.FILLING
        entry.state_since = time()
        entry.save(update_fields=["state", "state_since"])

    path = file_path(entry)
    try:
        CACHE_DIR.mkdir(parents=True, exist_ok=True)
        with path.open("xb") as file, httpx.stream("GET", url, follow_redirects=True) as response:
            response.raise_for_status()
            for chunk in response.iter_bytes():
                file.write(chunk)
            file.flush()
            os.fsync(file.fileno())
            stat = os.fstat(file.fileno())
        completed = time()
        published = InputCacheFile.objects.filter(
            pk=entry_id, state=InputCacheFile.State.FILLING
        ).update(
            state=InputCacheFile.State.READY,
            completed=completed,
            expires=expires_at(completed, ttl),
            size=stat.st_size,
            ctime_ns=stat.st_ctime_ns,
        )
        if not published:
            path.unlink(missing_ok=True)
    except (httpx.HTTPError, httpx.InvalidURL, OSError, ValueError) as exc:
        logger.warning("Input cache fill %s failed (%s)", entry_id, type(exc).__name__)
        InputCacheFile.objects.filter(pk=entry_id).update(state=InputCacheFile.State.FAILED)
        path.unlink(missing_ok=True)


@transaction.atomic
def sweep() -> None:
    now = time()
    used = 0
    candidates: list[InputCacheFile | JobCacheEntry] = []
    for entry in InputCacheFile.objects.select_for_update().order_by("expires", "id"):
        if preparing(entry):
            continue
        path = file_path(entry)
        protected = any(now < deadline for deadline in entry.pending.values())
        if entry.state == InputCacheFile.State.READY and intact(entry):
            if protected or (entry.expires is not None and now < entry.expires and entry.digest):
                used += entry.size
                if not protected:
                    candidates.append(entry)
                continue
        path.unlink(missing_ok=True)
        entry.delete()

    # Lock generations before reading their pins, just as admission does.
    results = list(
        JobCacheEntry.objects.select_for_update(skip_locked=True).defer("response").order_by("id")
    )
    pinned = set(
        AcceptedJob.objects.filter(
            cached_result_id__isnull=False,
            status__in=[AcceptedJob.Status.WAITING_FOR_PAYLOAD, AcceptedJob.Status.RUNNING],
            updated_at__gte=timezone.now() - timedelta(seconds=MAX_EXECUTOR_TIMEOUT),
        ).values_list("cached_result_id", flat=True)
    )
    for result in results:
        if result.id in pinned or (result.fingerprint is None and now < result.expires):
            used += result.size
        elif now >= result.expires or not job_cache.files_intact(result):
            job_cache.remove(result)
        else:
            used += result.size
            candidates.append(result)

    for candidate in sorted(candidates, key=lambda item: item.expires or 0):
        if used <= settings.MINER_CACHE_MAX_BYTES:
            break
        used -= candidate.size
        if isinstance(candidate, JobCacheEntry):
            job_cache.remove(candidate)
        else:
            file_path(candidate).unlink(missing_ok=True)
            candidate.delete()
