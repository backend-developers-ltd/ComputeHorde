import logging
import secrets

from compute_horde.executor_class import MAX_EXECUTOR_TIMEOUT
from django.core.signing import BadSignature, TimestampSigner
from django.db import DatabaseError
from django.http import HttpRequest

from .models import AcceptedJob

logger = logging.getLogger(__name__)
TOKEN_SALT = "compute-horde.miner.input-cache"
OUTPUT_TOKEN_SALT = "compute-horde.miner.output-cache"


def issue_cache_token() -> str:
    return TimestampSigner(salt=TOKEN_SALT).sign(secrets.token_urlsafe(24))


def _verified_token(request: HttpRequest, salt: str) -> str | None:
    scheme, _, token = request.headers.get("Authorization", "").partition(" ")
    if scheme.lower() != "bearer" or not token:
        return None
    try:
        return TimestampSigner(salt=salt).unsign(token, max_age=int(MAX_EXECUTOR_TIMEOUT))
    except BadSignature:
        return None


def authenticated(request: HttpRequest) -> bool:
    return _verified_token(request, TOKEN_SALT) is not None


async def issue_output_cache_token(executor_token: str) -> str | None:
    try:
        job = (
            await AcceptedJob.objects.only("initial_job_details")
            .filter(executor_token=executor_token, cached_result_id=None)
            .afirst()
        )
    except DatabaseError:
        logger.exception("Could not issue output cache token")
        return None
    if job is None or not job.job_fingerprint:
        return None
    return TimestampSigner(salt=OUTPUT_TOKEN_SALT).sign(str(job.pk))


def output_cache_job(request: HttpRequest) -> AcceptedJob | None:
    pk = _verified_token(request, OUTPUT_TOKEN_SALT)
    if pk is None:
        return None
    return AcceptedJob.objects.filter(
        pk=pk, status__in=[AcceptedJob.Status.RUNNING, AcceptedJob.Status.FINISHED]
    ).first()
