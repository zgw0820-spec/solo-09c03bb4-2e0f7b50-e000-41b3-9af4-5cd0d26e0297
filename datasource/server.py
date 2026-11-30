#!/usr/bin/env python3
"""Local Prometheus-compatible data source (stdlib only, no dependencies).

Serves raw samples from a fixture file through a minimal subset of the
Prometheus HTTP API:

  GET /api/v1/query?query=<metric>{k="v"}[<dur>s]&time=<unix|rfc3339>
      -> matrix result with raw [ts, "value"] pairs in (time-dur, time]
  GET /-/healthy -> 200

Environment:
  FIXTURE          path to the fixture JSON file (required)
  PORT             listen port (default 9101)
  STUB_LATENCY_MS  artificial per-request latency in milliseconds (default 0),
                   useful for exercising in-flight query behaviour
"""
from __future__ import annotations

import json
import os
import re
import sys
import time
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

QUERY_RE = re.compile(
    r"^\s*(?P<metric>[a-zA-Z_:][a-zA-Z0-9_:]*)"
    r"(?:\{(?P<labels>[^}]*)\})?"
    r"\[(?P<dur>[0-9]+)s\]\s*$"
)
LABEL_RE = re.compile(r'\s*([a-zA-Z_][a-zA-Z0-9_]*)\s*=\s*"([^"]*)"\s*')


def parse_time_param(raw: str) -> float:
    try:
        return float(raw)
    except ValueError:
        pass
    dt = datetime.fromisoformat(raw)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.timestamp()


def parse_labels(raw: str | None) -> dict:
    labels = {}
    if not raw:
        return labels
    for part in raw.split(","):
        part = part.strip()
        if not part:
            continue
        m = LABEL_RE.fullmatch(part)
        if not m:
            raise ValueError(f"unsupported label matcher: {part!r} (only k=\"v\")")
        labels[m.group(1)] = m.group(2)
    return labels


class DataSource:
    def __init__(self, fixture_path: str):
        with open(fixture_path, "r", encoding="utf-8") as fh:
            doc = json.load(fh)
        self.series = doc.get("series", [])

    def query_range_vector(self, metric: str, labels: dict, end: float, dur: float):
        result = []
        for s in self.series:
            m = s.get("metric", {})
            if m.get("__name__") != metric:
                continue
            if any(m.get(k) != v for k, v in labels.items()):
                continue
            values = [
                [float(t), str(v)]
                for t, v in s.get("samples", [])
                if end - dur < float(t) <= end
            ]
            values.sort(key=lambda x: x[0])
            result.append({"metric": m, "values": values})
        return result


def make_handler(source: DataSource, latency_s: float):
    class Handler(BaseHTTPRequestHandler):
        server_version = "prom-stub/1.0"

        def _send_json(self, code: int, payload: dict):
            body = json.dumps(payload).encode()
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def _prom_error(self, code: int, err_type: str, msg: str):
            self._send_json(
                code, {"status": "error", "errorType": err_type, "error": msg}
            )

        def do_GET(self):  # noqa: N802 (stdlib naming)
            if latency_s > 0:
                time.sleep(latency_s)
            parsed = urlparse(self.path)
            if parsed.path == "/-/healthy":
                body = b"OK\n"
                self.send_response(200)
                self.send_header("Content-Type", "text/plain")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return
            if parsed.path != "/api/v1/query":
                self._prom_error(404, "not_found", f"unknown endpoint: {parsed.path}")
                return
            params = parse_qs(parsed.query)
            raw_query = params.get("query", [""])[0]
            raw_time = params.get("time", [None])[0]
            m = QUERY_RE.match(raw_query)
            if not m:
                self._prom_error(
                    400,
                    "bad_data",
                    "only range-vector selectors like "
                    'http_requests_total{job="gw"}[300s] are supported',
                )
                return
            try:
                labels = parse_labels(m.group("labels"))
            except ValueError as exc:
                self._prom_error(400, "bad_data", str(exc))
                return
            try:
                end = parse_time_param(raw_time) if raw_time else time.time()
            except ValueError:
                self._prom_error(400, "bad_data", f"invalid time: {raw_time!r}")
                return
            result = source.query_range_vector(
                m.group("metric"), labels, end, float(m.group("dur"))
            )
            self._send_json(
                200,
                {"status": "success", "data": {"resultType": "matrix", "result": result}},
            )

        def log_message(self, fmt, *args):
            sys.stderr.write(
                "%s - %s\n" % (self.address_string(), fmt % args)
            )

    return Handler


def main() -> int:
    fixture = os.environ.get("FIXTURE")
    if not fixture:
        print("FIXTURE env var is required", file=sys.stderr)
        return 2
    port = int(os.environ.get("PORT", "9101"))
    latency_s = float(os.environ.get("STUB_LATENCY_MS", "0")) / 1000.0
    source = DataSource(fixture)
    server = ThreadingHTTPServer(
        ("0.0.0.0", port), make_handler(source, latency_s)
    )
    print(
        f"serving {fixture} on :{port} "
        f"({len(source.series)} series, latency {latency_s * 1000:.0f}ms)",
        file=sys.stderr,
    )
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    return 0


if __name__ == "__main__":
    sys.exit(main())
