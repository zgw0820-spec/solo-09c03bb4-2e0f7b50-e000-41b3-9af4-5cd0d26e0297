"""Pure query-planning and counter-math helpers (no I/O, unit-testable).

Routing rule: a sample at time t is owned by the OLD shard when
t < switchover, and by the NEW shard when t >= switchover.
"""
from __future__ import annotations

import re
from datetime import datetime, timezone

METRIC_RE = re.compile(r"^[a-zA-Z_:][a-zA-Z0-9_:]*$")
# characters that would let `labels` break out of the selector we build
_LABEL_FORBIDDEN = re.compile(r"[{}\[\]\r\n]")


class QueryError(Exception):
    """Base class for errors surfaced to the API caller."""

    error = "query_error"
    http_status = 422

    def __init__(self, detail: str):
        super().__init__(detail)
        self.detail = detail


class InvalidRequest(QueryError):
    error = "invalid_request"
    http_status = 400


class ShardUnavailable(QueryError):
    error = "shard_unavailable"
    http_status = 502

    def __init__(self, shard: str, detail: str):
        super().__init__(f"{shard} shard read failed: {detail}")
        self.shard = shard


class MissingBaseline(QueryError):
    error = "missing_baseline"


class NoSamplesInWindow(QueryError):
    error = "no_samples_in_window"


class AmbiguousSeries(QueryError):
    error = "ambiguous_series"


def parse_time(value) -> float:
    """Accept unix seconds (int/float/numeric string) or an RFC3339 string."""
    if isinstance(value, bool):
        raise InvalidRequest(f"invalid timestamp: {value!r}")
    if isinstance(value, (int, float)):
        return float(value)
    if isinstance(value, str):
        s = value.strip()
        try:
            return float(s)
        except ValueError:
            pass
        try:
            dt = datetime.fromisoformat(s)
        except ValueError:
            raise InvalidRequest(f"unparseable timestamp: {value!r}")
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.timestamp()
    raise InvalidRequest(f"invalid timestamp: {value!r}")


def rfc3339(ts: float) -> str:
    return datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def build_selector(metric: str, labels: str | None) -> str:
    if not metric or not METRIC_RE.match(metric):
        raise InvalidRequest(f"invalid metric name: {metric!r}")
    if labels:
        if _LABEL_FORBIDDEN.search(labels):
            raise InvalidRequest("labels must not contain { } [ ] or newlines")
        return f"{metric}{{{labels}}}"
    return metric


def shard_for(t: float, switchover: float) -> str:
    return "new" if t >= switchover else "old"


def latest_baseline(samples, start: float, lookback: float):
    """Most recent sample in [start-lookback, start] (inclusive), or None."""
    best = None
    for t, v in samples:
        if start - lookback <= t <= start:
            if best is None or t > best[0]:
                best = (t, v)
    return best


def compute_increase(baseline_value: float, samples):
    """Accumulate adjacent sample differences.

    `samples` is a sorted list of (t, value) strictly after the baseline.
    When the reading drops (counter reset / process restart / shard
    boundary), the later reading itself is counted.
    """
    total = 0.0
    resets = 0
    deltas = []
    prev = baseline_value
    for t, v in samples:
        if v < prev:
            resets += 1
            total += v
            deltas.append({"time": t, "delta": v, "reset": True})
        else:
            total += v - prev
            deltas.append({"time": t, "delta": v - prev, "reset": False})
        prev = v
    return total, resets, deltas


async def execute_query(start, end, selector, switchover, lookback, fetcher):
    """Run the two-shard query against an injectable `fetcher`.

    fetcher(shard, lo, hi) -> sorted list[(t, value)] of raw samples in
    [lo, hi]; it must raise ShardUnavailable when the shard cannot be read.

    Only shards that actually own needed timestamps are contacted, so a
    query fully served by one side succeeds even when the other is down.
    Returns a result dict; raises QueryError subclasses on failure.
    """
    shards_queried: list[str] = []
    fetch_ranges: dict[str, dict] = {}
    new_samples: list[tuple[float, float]] = []
    old_samples: list[tuple[float, float]] = []

    # --- new shard owns [switchover, +inf); consult it first so that a
    # baseline found there makes the old shard unnecessary ---
    if end >= switchover:
        lo = max(start - lookback, switchover)
        new_samples = await fetcher("new", lo, end)
        shards_queried.append("new")
        fetch_ranges["new"] = {"start": lo, "end": end}

    baseline = latest_baseline(new_samples, start, lookback)
    baseline_shard = "new" if baseline is not None else None

    # --- old shard owns (-inf, switchover); needed for window samples when
    # start < switchover, or for the baseline when the new side had none ---
    need_old_window = start < switchover
    need_old_baseline = baseline is None and (start - lookback) < switchover
    if need_old_window or need_old_baseline:
        lo = start - lookback
        hi = min(end, switchover)
        raw = await fetcher("old", lo, hi)
        shards_queried.append("old")
        fetch_ranges["old"] = {"start": lo, "end": hi}
        # a sample exactly at the switchover instant belongs to the new shard
        old_samples = [(t, v) for t, v in raw if t < switchover]
        if baseline is None:
            baseline = latest_baseline(old_samples, start, lookback)
            baseline_shard = "old" if baseline is not None else None

    if baseline is None:
        raise MissingBaseline(
            f"no sample within [{rfc3339(start - lookback)}, {rfc3339(start)}] "
            f"(start minus {lookback:g}s lookback) on the queried shard(s): "
            f"{shards_queried or 'none'}"
        )

    merged = [(t, v, shard_for(t, switchover)) for t, v in old_samples + new_samples]
    window = sorted((s for s in merged if start < s[0] <= end), key=lambda s: s[0])
    if not window:
        raise NoSamplesInWindow(
            f"no samples in ({rfc3339(start)}, {rfc3339(end)}] on the queried "
            f"shard(s): {shards_queried}"
        )

    total, resets, deltas = compute_increase(
        baseline[1], [(t, v) for t, v, _ in window]
    )
    for d, (t, _v, shard) in zip(deltas, window):
        d["shard"] = shard

    return {
        "selector": selector,
        "start": start,
        "end": end,
        "switchover": switchover,
        "baseline": {"time": baseline[0], "value": baseline[1], "shard": baseline_shard},
        "total": total,
        "resets": resets,
        "samples": [
            {"time": t, "value": v, "shard": shard} for t, v, shard in window
        ],
        "deltas": deltas,
        "shards_queried": shards_queried,
        "fetch_ranges": fetch_ranges,
    }
