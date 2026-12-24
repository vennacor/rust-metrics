import json
import os

import redis
from django.conf import settings
from django.core.wsgi import get_wsgi_application
from django.http import JsonResponse
from django.urls import include, path
from django.views.decorators.http import require_POST

REDIS_URL = os.environ.get("REDIS_URL", "redis://127.0.0.1:6379/0")

settings.configure(
    ALLOWED_HOSTS=["*"],
    LOGGING={
        "version": 1,
        "disable_existing_loggers": False,
        "handlers": {"console": {"class": "logging.StreamHandler"}},
        "loggers": {"django.request": {"handlers": ["console"]}},
    },
    ROOT_URLCONF=__name__,
    INSTALLED_APPS=["django_metrics"],
    MIDDLEWARE=["django_metrics.middleware.MetricsMiddleware"],
    METRICS={
        "LICENSE": "community",
        "NAMESPACE": "shop",
        "PREFIX": "metrics:",
        "REDIS_URL": REDIS_URL,
        "DEFAULT_LABELS": {"environment": "demo"},
    },
)
application = get_wsgi_application()

from django_metrics import metrics  # noqa: E402

jobs_total = metrics.counter("jobs_total", "Jobs", ["queue", "result"])
queue = redis.Redis.from_url(REDIS_URL)


@require_POST
def orders(request):
    job = {"id": queue.incr("order_id"), "fail": request.GET.get("fail") == "1"}
    queue.rpush("jobs", json.dumps(job))
    jobs_total.inc(queue="mail", result="queued")
    return JsonResponse(job)


urlpatterns = [path("orders", orders), path("", include("django_metrics.urls"))]
