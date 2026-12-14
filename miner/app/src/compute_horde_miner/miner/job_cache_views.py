import logging

from django.core.files.uploadedfile import UploadedFile
from django.http import HttpRequest, HttpResponse
from django.views.decorators.csrf import csrf_exempt
from django.views.decorators.http import require_POST

from . import job_cache
from .input_cache_auth import output_cache_job
from .input_cache_views import unauthorized

logger = logging.getLogger(__name__)


@csrf_exempt
@require_POST
def upload_outputs(request: HttpRequest) -> HttpResponse:
    job = output_cache_job(request)
    if job is None:
        return unauthorized()
    try:
        upload = request.FILES.get("outputs")
        if not isinstance(upload, UploadedFile) or upload.file is None:
            return HttpResponse(status=400)
        if not job_cache.receive(job, upload.file):
            return HttpResponse(status=409)
    except Exception:
        logger.warning("Could not cache outputs for job %s", job.job_uuid, exc_info=True)
        job_cache.discard(job)
        return HttpResponse(status=400)
    return HttpResponse(status=204)
