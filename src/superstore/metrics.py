"""Metrics for Prometheus.

They are served on a port of their own (SUPERSTORE_METRICS_PORT, off by
default), never on the APIs, so publishing an API does not publish them.
Labels only take values from fixed sets: route templates, not paths."""

from __future__ import annotations

import logging
import os
import time

from prometheus_client import REGISTRY, Counter, Gauge, Histogram, start_http_server

log = logging.getLogger("superstore.metrics")

REQUESTS = Counter("superstore_http_requests_total", "Requests answered", ["service", "method", "route", "status"])
SECONDS = Histogram("superstore_http_request_seconds", "Time to answer", ["service", "route"],
                    buckets=(.005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30, 60))
ROWS = Counter("superstore_rows_appended_total", "Rows stored by appends", registry=None)
QUERIES = Gauge("superstore_queries_running", "Queries running now", registry=None)
RETRIES = Counter("superstore_metadata_retries_total", "Metadata calls that were repeated", ["service", "reason"])
CACHE_BYTES = Gauge("superstore_cache_bytes", "Size of the read gateway's file cache", registry=None)
CACHE_LIMIT = Gauge("superstore_cache_limit_bytes", "Size above which cached files are deleted", registry=None)
CACHE_EVICTED = Counter("superstore_cache_evicted_total", "Files deleted from the cache", registry=None)
LOOP_ERRORS = Counter("superstore_compactor_errors_total", "Failed passes of the compactor", ["loop"], registry=None)
METADATA_UP = Gauge("superstore_metadata_up", "1 if the compactor can reach the metadata store", registry=None)
TABLES = Gauge("superstore_tables", "Tables in the warehouse", registry=None)
PENDING = Gauge("superstore_pending_batches", "Batches stored but not readable yet", registry=None)
OLDEST_PENDING = Gauge("superstore_oldest_pending_seconds", "Age of the oldest batch that is not readable yet", registry=None)
LAST_BACKUP = Gauge("superstore_last_backup_timestamp_seconds", "When the last successful backup finished, or 0", registry=None)

# A gauge that nobody sets reads 0, and 0 means trouble for some of them. So
# each service only exports the metrics that it keeps up to date.
OWNED = {
    "write-api": (ROWS,),
    "read-api": (QUERIES, CACHE_BYTES, CACHE_LIMIT, CACHE_EVICTED),
    "compactor": (LOOP_ERRORS, METADATA_UP, TABLES, PENDING, OLDEST_PENDING, LAST_BACKUP),
}

service = "other"  # what this process is


def start(name: str) -> None:
    global service
    service = name
    port = int(os.environ.get("SUPERSTORE_METRICS_PORT") or 0)
    if port:
        for m in OWNED.get(name, ()):
            REGISTRY.register(m)
        start_http_server(port)
        log.info("metrics on port %d", port)


class HttpMetrics:
    """ASGI middleware that counts and times requests. It goes around all
    others, so refused requests count as well."""

    def __init__(self, app, name: str):
        self.app, self.name = app, name

    async def __call__(self, scope, receive, send) -> None:
        if scope["type"] != "http":
            return await self.app(scope, receive, send)
        start, status = time.perf_counter(), 500

        async def watch(message) -> None:
            nonlocal status
            if message["type"] == "http.response.start":
                status = message["status"]
            await send(message)

        try:
            await self.app(scope, receive, watch)
        finally:
            route = getattr(scope.get("route"), "path", "other")
            method = scope["method"] if scope["method"] in ("GET", "POST", "DELETE", "HEAD") else "other"
            REQUESTS.labels(self.name, method, route, status).inc()
            SECONDS.labels(self.name, route).observe(time.perf_counter() - start)
