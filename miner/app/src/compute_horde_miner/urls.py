from django.conf import settings
from django.contrib.admin.sites import site
from django.urls import include, path
from django.views.generic import RedirectView

from .miner import input_cache_views, job_cache_views
from .miner.business_metrics import metrics_manager
from .miner.metrics import metrics_view
from .miner.views import get_version

urlpatterns = [
    path("v1/output-cache/files", job_cache_views.upload_outputs, name="output-cache"),
    path("v1/input-cache/files", input_cache_views.request_file, name="input-cache"),
    path(
        "v1/input-cache/files/<uuid:file_id>", input_cache_views.get_file, name="input-cache-file"
    ),
    path("admin/", site.urls),
    path("", RedirectView.as_view(url="/admin/"), name="home"),
    path("version", get_version, name="get-version"),
    path("metrics", metrics_view, name="prometheus-django-metrics"),
    path("business-metrics", metrics_manager.view, name="prometheus-business-metrics"),
]

if settings.DEBUG_TOOLBAR:
    urlpatterns += [
        path("__debug__/", include("debug_toolbar.urls")),
    ]
