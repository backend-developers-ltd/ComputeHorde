from collections.abc import AsyncIterator
from typing import BinaryIO
from uuid import UUID

from asgiref.sync import sync_to_async
from compute_horde_core.volume import HTTPInputCachePolicy
from django.core.handlers.asgi import ASGIRequest
from django.db import transaction
from django.http import FileResponse, HttpRequest, HttpResponse
from django.urls import reverse
from django.views.decorators.csrf import csrf_exempt
from django.views.decorators.http import require_GET, require_POST
from kombu.exceptions import OperationalError
from pydantic import ValidationError

from . import input_cache
from .input_cache_auth import authenticated
from .models import InputCacheFile
from .tasks import fill_input_cache


class CacheRequest(HTTPInputCachePolicy):
    url: str


def unauthorized() -> HttpResponse:
    return HttpResponse(status=401, headers={"WWW-Authenticate": "Bearer"})


def preparing(location: str) -> HttpResponse:
    return HttpResponse(status=202, headers={"Location": location, "Retry-After": "1"})


@csrf_exempt
@require_POST
def request_file(request: HttpRequest) -> HttpResponse:
    if not authenticated(request):
        return unauthorized()
    try:
        volume = CacheRequest.model_validate_json(request.body)
    except ValidationError:
        return HttpResponse(status=400)
    if volume.cache_key is None or volume.cache_ttl_seconds is None:
        return HttpResponse(status=400)

    entry, created, delivery = input_cache.reserve(volume.cache_key, volume.cache_ttl_seconds)
    path = reverse("input-cache-file", args=[entry.id])
    location = f"{path}?delivery={delivery}"
    if created:
        try:
            fill_input_cache.apply_async(
                args=(str(entry.id), volume.url, volume.cache_ttl_seconds),
                headers={"argsrepr": f"({entry.id}, <url>, {volume.cache_ttl_seconds})"},
            )
        except OperationalError:
            InputCacheFile.objects.filter(pk=entry.pk, state=InputCacheFile.State.QUEUED).update(
                state=InputCacheFile.State.FAILED
            )
            return HttpResponse(status=503)
    if entry.state == InputCacheFile.State.READY:
        return HttpResponse(status=303, headers={"Location": location})
    return preparing(location)


async def file_chunks(file: BinaryIO) -> AsyncIterator[bytes]:
    read = sync_to_async(file.read)
    while chunk := await read(256 * 1024):
        yield chunk


@require_GET
def get_file(request: HttpRequest, file_id: UUID) -> HttpResponse | FileResponse:
    if not authenticated(request):
        return unauthorized()
    return serve_file(request, file_id)


@transaction.atomic
def serve_file(request: HttpRequest, file_id: UUID) -> HttpResponse | FileResponse:
    entry = InputCacheFile.objects.select_for_update().filter(pk=file_id).first()
    if entry is None:
        return HttpResponse(status=410)
    if input_cache.preparing(entry):
        return preparing(request.get_full_path())
    if entry.state != InputCacheFile.State.READY:
        return HttpResponse(status=424)
    try:
        file = input_cache.file_path(entry).open("rb")
    except FileNotFoundError:
        return HttpResponse(status=410)
    if entry.pending.pop(request.GET.get("delivery"), None) is not None:
        entry.save(update_fields=["pending"])
    # The open handle survives eviction after the last waiting executor gets here.
    response = FileResponse(file, content_type="application/octet-stream")
    if isinstance(request, ASGIRequest):
        response.streaming_content = file_chunks(file)
    return response
