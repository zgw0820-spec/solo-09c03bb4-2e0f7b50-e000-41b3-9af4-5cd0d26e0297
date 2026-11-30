"""FastAPI query service for the migrated gateway request counter.

Reads raw `http_requests_total` samples from two Prometheus shards:
samples before the switchover instant come from the old shard, samples
from that instant onward come from the new shard.
"""
from __future__ import annotations

import httpx
from fastapi import FastAPI, Query
from fastapi.responses import JSONResponse
from pydantic import BaseModel

import core
import prom_client
from config import Settings, SwitchoverStore, load_initial_switchover

settings = Settings()
store = SwitchoverStore(load_initial_switchover())

app = FastAPI(
    title="gateway-counter-query",
    version="1.0.0",
    description="Query http_requests_total across an old/new Prometheus shard switchover.",
)


def _num(x: float):
    """Render integral floats as ints for readability."""
    f = float(x)
    return int(f) if f.is_integer() else f


@app.exception_handler(core.QueryError)
async def query_error_handler(_request, exc: core.QueryError):
    return JSONResponse(
        status_code=exc.http_status,
        content={
            "status": "error",
            "error": exc.error,
            "detail": exc.detail,
            **exc.extra,
        },
    )


@app.get("/healthz")
async def healthz():
    return {"status": "ok"}


@app.get("/config")
async def get_config():
    sw = store.snapshot()
    return {
        "switchover": _num(sw),
        "switchover_rfc3339": core.rfc3339(sw),
        "old_shard_url": settings.old_shard_url,
        "new_shard_url": settings.new_shard_url,
        "baseline_lookback_seconds": _num(settings.baseline_lookback),
    }


class SwitchoverUpdate(BaseModel):
    switchover: float | int | str


@app.put("/config/switchover")
async def put_switchover(body: SwitchoverUpdate):
    """Move the switchover instant. Queries already in flight keep the
    value they captured when they were accepted."""
    value = core.parse_time(body.switchover)
    old, new = store.update(value)
    return {
        "status": "success",
        "old": _num(old),
        "new": _num(new),
        "new_rfc3339": core.rfc3339(new),
    }


@app.get("/query")
async def query(
    start: str = Query(..., description="unix seconds or RFC3339"),
    end: str = Query(..., description="unix seconds or RFC3339"),
    metric: str = Query("http_requests_total"),
    labels: str | None = Query(
        None, description='optional label matchers, e.g. job="gateway",instance="gw-1"'
    ),
):
    start_ts = core.parse_time(start)
    end_ts = core.parse_time(end)
    if not end_ts > start_ts:
        raise core.InvalidRequest("end must be greater than start")
    selector = core.build_selector(metric, labels)

    # acceptance-time snapshot: later PUT /config/switchover calls do not
    # affect this in-flight query
    switchover = store.snapshot()
    lookback = settings.baseline_lookback

    async with httpx.AsyncClient() as client:

        async def fetcher(shard: str, lo: float, hi: float):
            base_url = (
                settings.old_shard_url if shard == "old" else settings.new_shard_url
            )
            try:
                series = await prom_client.fetch_matrix(
                    client, base_url, selector, lo, hi, settings.http_timeout
                )
            except prom_client.PromReadError as exc:
                raise core.ShardUnavailable(shard, str(exc)) from exc
            # hand the raw reply to core: series selection happens there,
            # using the acceptance-time switchover and this query's needed
            # range — a series the shard merely returned (e.g. a stray
            # scrape at the switchover instant) must not count
            return [
                {
                    "metric": s.get("metric", {}),
                    "values": [
                        (float(ts), float(val))
                        for ts, val in s.get("values", [])
                    ],
                }
                for s in series
            ]

        result = await core.execute_query(
            start_ts, end_ts, selector, switchover, lookback, fetcher
        )

    return {
        "status": "success",
        "selector": result["selector"],
        "start": _num(result["start"]),
        "end": _num(result["end"]),
        "switchover": _num(result["switchover"]),
        "switchover_rfc3339": core.rfc3339(result["switchover"]),
        "baseline": {
            "time": _num(result["baseline"]["time"]),
            "value": _num(result["baseline"]["value"]),
            "shard": result["baseline"]["shard"],
        },
        "total": _num(result["total"]),
        "resets": result["resets"],
        "series": result["series"],
        "samples": [
            {"time": _num(s["time"]), "value": _num(s["value"]), "shard": s["shard"]}
            for s in result["samples"]
        ],
        "deltas": [
            {"time": _num(d["time"]), "delta": _num(d["delta"]),
             "reset": d["reset"], "shard": d["shard"]}
            for d in result["deltas"]
        ],
        "shards_queried": result["shards_queried"],
        "fetch_ranges": {
            k: {"start": _num(v["start"]), "end": _num(v["end"])}
            for k, v in result["fetch_ranges"].items()
        },
    }
