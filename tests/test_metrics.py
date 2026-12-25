import json
import re
import subprocess
import sys
from pathlib import Path

from fastapi import FastAPI
from fastapi.testclient import TestClient
from prometheus_client import REGISTRY

from superstore import metrics

ROOT = Path(__file__).parent.parent


def exported(service: str) -> set[str]:
    """Metric names of a service, from a process of its own."""
    code = f"""
import socket, urllib.request, os
with socket.socket() as s:
    s.bind(("127.0.0.1", 0)); port = s.getsockname()[1]
os.environ["SUPERSTORE_METRICS_PORT"] = str(port)
from superstore import metrics
metrics.start({service!r})
print(urllib.request.urlopen(f"http://127.0.0.1:{{port}}/metrics").read().decode())"""
    out = subprocess.run([sys.executable, "-c", code], check=True, capture_output=True, text=True).stdout
    return set(re.findall(r"^# TYPE (superstore_\w+)", out, re.M))


def test_each_service_exports_only_what_it_updates():
    """An unset gauge reads 0, which for these would raise false alerts."""
    names = {s: exported(s) for s in metrics.OWNED}
    for name in ("superstore_metadata_up", "superstore_last_backup_timestamp_seconds", "superstore_tables"):
        assert [s for s in names if name in names[s]] == ["compactor"]
    assert [s for s in names if "superstore_cache_bytes" in names[s]] == ["read-api"]

    # Alerts and dashboard only use metrics that exist.
    known = set().union(*names.values())
    used = (ROOT / "deploy/alerts.yml").read_text()
    for p in json.loads((ROOT / "deploy/grafana/dashboards/superstore.json").read_text())["panels"]:
        used += "".join(" " + t["expr"] for t in p["targets"])
    for name in set(re.findall(r"superstore_\w+", used)):
        assert name in known or re.sub(r"_bucket$", "", name) in known, name


def test_requests_are_counted_by_route_not_by_path():
    app = FastAPI()
    app.add_middleware(metrics.HttpMetrics, name="test")

    @app.get("/things/{name}")
    def thing(name: str) -> str:
        return name

    c = TestClient(app)
    for i in range(3):
        c.get(f"/things/{i}")
        c.get(f"/nowhere/{i}")

    def count(route: str, status: str) -> float | None:
        return REGISTRY.get_sample_value("superstore_http_requests_total", {
            "service": "test", "method": "GET", "route": route, "status": status})

    assert count("/things/{name}", "200") == 3 and count("other", "404") == 3
