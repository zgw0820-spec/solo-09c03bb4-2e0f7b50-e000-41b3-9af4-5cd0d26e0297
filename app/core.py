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

    def __init__(self, detail: str, extra: dict | None = None):
        super().__init__(detail)
        self.detail = detail
        # structured fields merged into the error response body
        self.extra = extra or {}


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

    def __init__(self, detail: str, label_sets):
        super().__init__(
            detail,
            extra={
                # full label sets in conflict + the keys they differ on
                "conflicting_series": [dict(ls) for ls in label_sets],
                "conflicting_labels": diff_labels(label_sets),
            },
        )


def canonical_labels(labels: dict) -> tuple:
    """A series' full Prometheus label set as a comparable, hashable key."""
    return tuple(sorted(labels.items()))


def diff_labels(label_sets) -> dict:
    """Label keys whose values differ across the given full label sets.

    Returns {key: [distinct values]}; a key missing on some series is
    reported with a None entry. This is what "conflicting labels" means in
    the ambiguous_series error.
    """
    keys: set = set()
    for ls in label_sets:
        keys.update(ls)
    diff = {}
    for k in sorted(keys):
        values = {ls.get(k) for ls in label_sets}
        if len(values) > 1:
            diff[k] = sorted(values, key=lambda v: (v is None, v))
    return diff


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


def select_series(shard: str, raw_series, lo: float, hi: float,
                  switchover: float, selector: str):
    """Reduce one shard's raw reply to the single series this query may use.

    A series only counts when it holds at least one sample that is both
    inside the needed range [lo, hi] and owned by this shard under the
    acceptance-time switchover (old: t < switchover, new: t >= switchover).
    A series the shard merely *returned* — e.g. a stray scrape sitting
    exactly at the switchover instant, which belongs to the other shard, or
    samples outside the needed range — is ignored, so it cannot trigger a
    false ambiguity. Raises AmbiguousSeries when more than one distinct
    full label set still has owned samples. Returns (labels|None, samples).
    """
    by_labels: dict[tuple, dict] = {}
    for entry in raw_series:
        labels = dict(entry.get("metric") or {})
        owned = []
        for t, v in entry.get("values", []):
            t = float(t)
            if lo <= t <= hi and (t >= switchover) == (shard == "new"):
                owned.append((t, float(v)))
        if not owned:
            continue
        key = canonical_labels(labels)
        slot = by_labels.setdefault(key, {"labels": labels, "samples": []})
        slot["samples"].extend(owned)
    if len(by_labels) > 1:
        label_sets = [slot["labels"] for slot in by_labels.values()]
        raise AmbiguousSeries(
            f"selector {selector!r} matched {len(label_sets)} series with "
            f"samples owned by the {shard} shard in "
            f"[{rfc3339(lo)}, {rfc3339(hi)}]; refine `labels` to pick one",
            label_sets,
        )
    if not by_labels:
        return None, []
    slot = next(iter(by_labels.values()))
    return slot["labels"], sorted(set(slot["samples"]))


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

    fetcher(shard, lo, hi) -> list of {"metric": {label: value, ...},
    "values": [(t, value), ...]} — the shard's raw reply. It must raise
    ShardUnavailable when the shard cannot be read, and it is called at
    most once per shard. Sample ownership follows the acceptance-time
    `switchover`; only shards that own needed timestamps are contacted, so
    a query fully served by the new side succeeds even when the old shard
    is down (and vice versa). Series identity is judged per shard on the
    owned, in-range samples only, and the series actually used on both
    sides must share one full label set. Raises QueryError subclasses on
    failure.
    """
    shards_queried: list[str] = []
    fetch_ranges: dict[str, dict] = {}
    found: dict[str, tuple] = {}  # shard -> (labels|None, owned samples)

    async def load(shard: str, lo: float, hi: float) -> None:
        raw = await fetcher(shard, lo, hi)
        shards_queried.append(shard)
        fetch_ranges[shard] = {"start": lo, "end": hi}
        found[shard] = select_series(shard, raw, lo, hi, switchover, selector)

    # --- new shard owns [switchover, +inf); consult it first so that a
    # baseline found there makes the old shard unnecessary ---
    if end >= switchover:
        await load("new", max(start - lookback, switchover), end)

    new_labels, new_samples = found.get("new", (None, []))
    baseline = latest_baseline(new_samples, start, lookback)
    baseline_shard = "new" if baseline is not None else None

    # --- old shard owns (-inf, switchover); needed for window samples when
    # start < switchover, or for the baseline when the new side had none ---
    need_old_window = start < switchover
    need_old_baseline = baseline is None and (start - lookback) < switchover
    if need_old_window or need_old_baseline:
        await load("old", start - lookback, min(end, switchover))

    old_labels, old_samples = found.get("old", (None, []))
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

    # Every shard contributing to this result must be the same series:
    # accumulating a baseline from one full label set and increments from
    # another would mix unrelated counters (e.g. different instances).
    labels_used: dict[str, dict] = {}
    for shard in {baseline_shard} | {s[2] for s in window}:
        labels_used[shard] = new_labels if shard == "new" else old_labels
    if len({canonical_labels(ls) for ls in labels_used.values()}) > 1:
        label_sets = [labels_used[k] for k in sorted(labels_used)]
        raise AmbiguousSeries(
            f"selector {selector!r} resolves to different series on the "
            f"shards used by this query "
            f"({', '.join(f'{k} shard' for k in sorted(labels_used))}); "
            f"refusing to accumulate across different label sets — "
            f"refine `labels`",
            label_sets,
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
        "series": {
            shard: labels
            for shard, (labels, samples) in found.items()
            if labels is not None
        },
        "samples": [
            {"time": t, "value": v, "shard": shard} for t, v, shard in window
        ],
        "deltas": deltas,
        "shards_queried": shards_queried,
        "fetch_ranges": fetch_ranges,
    }
