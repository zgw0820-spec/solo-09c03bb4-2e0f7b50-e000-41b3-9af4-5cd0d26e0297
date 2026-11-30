"""Minimal async client for the Prometheus HTTP API.

Raw (un-stepped) samples are fetched with an instant query using a
range-vector selector: GET /api/v1/query?query=<selector>[<dur>s]&time=<end>
returns a matrix whose `values` are the actual stored samples in
(end-dur, end]. Works against real Prometheus and the local data source
in ../datasource, which speaks the same wire format.
"""
from __future__ import annotations

import math

import httpx


class PromReadError(Exception):
    pass


def _fmt_ts(ts: float) -> str:
    return f"{ts:.3f}"


async def fetch_matrix(
    client: httpx.AsyncClient,
    base_url: str,
    selector: str,
    start: float,
    end: float,
    timeout: float,
):
    """Return the `result` list (matrix) of raw series for [start, end]."""
    # range vectors are left-open: widen by 1s so a sample exactly at
    # `start` is included; the caller filters precisely afterwards
    duration_s = int(math.ceil(max(end - start, 0.0))) + 1
    url = base_url.rstrip("/") + "/api/v1/query"
    params = {
        "query": f"{selector}[{duration_s}s]",
        "time": _fmt_ts(end),
    }
    try:
        resp = await client.get(url, params=params, timeout=timeout)
    except httpx.HTTPError as exc:
        raise PromReadError(f"{type(exc).__name__}: {exc}") from exc
    if resp.status_code != 200:
        raise PromReadError(f"HTTP {resp.status_code}: {resp.text[:300]}")
    try:
        payload = resp.json()
    except ValueError as exc:
        raise PromReadError(f"invalid JSON in response: {exc}") from exc
    if payload.get("status") != "success":
        raise PromReadError(
            f"prometheus rejected the query: "
            f"{payload.get('errorType')}: {payload.get('error')}"
        )
    return payload.get("data", {}).get("result", [])
