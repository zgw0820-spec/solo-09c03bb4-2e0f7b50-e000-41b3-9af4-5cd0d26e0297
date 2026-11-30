"""Unit tests for the query core (no network; fetcher is injected)."""
import asyncio
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "app"))

import core  # noqa: E402

T = 1796025600  # 2026-11-30T08:00:00Z, matches datasource fixtures

OLD = [(T - 3600, 1000), (T - 2700, 1150), (T - 1800, 50), (T - 1200, 200),
       (T - 600, 380), (T - 300, 470), (T - 120, 560), (T - 60, 610),
       (T - 10, 640)]
NEW = [(T + 5, 3), (T + 60, 40), (T + 120, 95), (T + 300, 200),
       (T + 600, 10), (T + 1800, 400), (T + 3600, 900)]

GW1 = {"__name__": "http_requests_total", "job": "gateway", "instance": "gw-1"}


def series(samples, labels=None):
    """A raw series entry as returned by the shard (Prometheus matrix row)."""
    return {"metric": dict(GW1 if labels is None else labels),
            "values": list(samples)}


def make_fetcher(old=None, new=None, down=()):
    """fetcher(shard, lo, hi) -> raw series list, mimicking the real client:
    the shard's reply is returned verbatim; core does the precise
    [lo, hi] and ownership filtering. Default: one identically-labelled
    series per shard (clean migration)."""
    calls = []
    if old is None:
        old = [series(OLD)]
    if new is None:
        new = [series(NEW)]

    async def fetcher(shard, lo, hi):
        calls.append(shard)
        if shard in down:
            raise core.ShardUnavailable(shard, "connection refused (simulated)")
        data = old if shard == "old" else new
        return [{"metric": s["metric"], "values": list(s["values"])}
                for s in data]

    return fetcher, calls


def run(start, end, fetcher, switchover=T, lookback=300):
    return asyncio.run(
        core.execute_query(start, end, "http_requests_total", switchover,
                           lookback, fetcher)
    )


class ParseTimeTest(unittest.TestCase):
    def test_unix_number(self):
        self.assertEqual(core.parse_time(123), 123.0)
        self.assertEqual(core.parse_time("123.5"), 123.5)

    def test_rfc3339(self):
        self.assertEqual(core.parse_time("2026-11-30T08:00:00Z"), float(T))

    def test_invalid(self):
        with self.assertRaises(core.InvalidRequest):
            core.parse_time("not-a-time")


class SelectorTest(unittest.TestCase):
    def test_plain(self):
        self.assertEqual(core.build_selector("http_requests_total", None),
                         "http_requests_total")

    def test_labels(self):
        self.assertEqual(
            core.build_selector("m", 'job="gateway"'), 'm{job="gateway"}')

    def test_injection_rejected(self):
        for bad in ["", "x} or y", 'a{b="c"}', "9lives", "a b"]:
            with self.assertRaises(core.InvalidRequest, msg=bad):
                core.build_selector(bad, None)
        with self.assertRaises(core.InvalidRequest):
            core.build_selector("m", 'x="y"}[5m]')


class CounterMathTest(unittest.TestCase):
    def test_plain_increase(self):
        total, resets, _ = core.compute_increase(10, [(1, 15), (2, 25)])
        self.assertEqual((total, resets), (15, 0))

    def test_reset_counts_later_reading(self):
        # drop 10 -> 4 counts the later reading (4), then 4 -> 9 adds 5
        total, resets, _ = core.compute_increase(10, [(1, 4), (2, 9)])
        self.assertEqual((total, resets), (9, 1))

    def test_baseline_window_inclusive(self):
        samples = [(T - 300, 1), (T - 301, 2), (T, 3)]
        self.assertEqual(core.latest_baseline(samples, T, 300), (T, 3))
        self.assertEqual(core.latest_baseline(samples, T - 300, 300), (T - 300, 1))
        self.assertIsNone(core.latest_baseline([(T - 301, 2)], T - 300, 0))

    def test_shard_boundary(self):
        self.assertEqual(core.shard_for(T - 0.001, T), "old")
        self.assertEqual(core.shard_for(T, T), "new")


class ExecuteQueryTest(unittest.TestCase):
    def test_cross_shard(self):
        fetcher, calls = make_fetcher()
        r = run(T - 600, T + 600, fetcher)
        self.assertEqual(r["total"], 470)
        self.assertEqual(r["resets"], 2)
        self.assertEqual(r["baseline"], {"time": T - 600, "value": 380, "shard": "old"})
        self.assertEqual(sorted(set(calls)), ["new", "old"])
        shards = [s["shard"] for s in r["samples"]]
        self.assertEqual(shards, ["old"] * 4 + ["new"] * 5)

    def test_old_side_only_new_shard_not_contacted(self):
        fetcher, calls = make_fetcher(down=("new",))
        r = run(T - 1800, T - 60, fetcher)
        self.assertEqual(r["total"], 560)
        self.assertEqual(calls, ["old"])

    def test_new_side_only_old_shard_not_contacted(self):
        # baseline window [T-240, T+60] straddles T, but the newest baseline
        # sample lives on the new shard, so the old shard stays untouched
        fetcher, calls = make_fetcher(down=("old",))
        r = run(T + 60, T + 3600, fetcher)
        self.assertEqual(r["total"], 1060)
        self.assertEqual(r["baseline"]["shard"], "new")
        self.assertEqual(calls, ["new"])

    def test_missing_baseline(self):
        fetcher, _ = make_fetcher()
        with self.assertRaises(core.MissingBaseline):
            run(T + 1200, T + 1500, fetcher)

    def test_no_samples_in_window(self):
        fetcher, _ = make_fetcher()
        with self.assertRaises(core.NoSamplesInWindow):
            run(T + 700, T + 800, fetcher)

    def test_needed_shard_down(self):
        fetcher, _ = make_fetcher(down=("old",))
        with self.assertRaises(core.ShardUnavailable) as ctx:
            run(T - 600, T + 600, fetcher)
        self.assertEqual(ctx.exception.http_status, 502)

    def test_switchover_moves_ownership(self):
        # with switchover pushed to T+1800 the same range is old-only
        fetcher, calls = make_fetcher()
        r = run(T - 600, T + 600, fetcher, switchover=T + 1800)
        self.assertEqual(r["total"], 260)
        self.assertEqual(calls, ["old"])

    def test_sample_exactly_at_switchover_belongs_to_new(self):
        old = [series([(T - 10, 100)])]
        new = [series([(T, 5), (T + 30, 20)])]
        fetcher, _ = make_fetcher(old=old, new=new)
        r = run(T - 10, T + 30, fetcher)
        # baseline 100 (old, T-10); then reset to 5 at T, +15 to 20
        self.assertEqual(r["total"], 20)
        self.assertEqual(r["samples"][0]["shard"], "new")
        self.assertEqual(r["samples"][0]["time"], T)


class SeriesSelectionTest(unittest.TestCase):
    """Series determination: ownership by the acceptance-time switchover,
    needed-range filtering, per-shard uniqueness, cross-shard identity."""

    def test_stray_series_at_switchover_ignored(self):
        # the old shard also returns a series whose only sample sits exactly
        # at the switchover instant -> owned by the new shard, must not
        # count as a second old-side series (the reported false positive)
        stray = series([(T, 1)], {**GW1, "instance": "gw-2"})
        fetcher, _ = make_fetcher(old=[series(OLD), stray])
        r = run(T - 600, T + 600, fetcher)
        self.assertEqual(r["total"], 470)
        self.assertEqual(r["series"]["old"]["instance"], "gw-1")

    def test_series_outside_needed_range_ignored(self):
        # a series whose samples all lie outside [start-lookback, end]
        # is not "valid" for this query and cannot cause ambiguity
        other = series([(T - 7200, 5)], {**GW1, "instance": "gw-9"})
        fetcher, _ = make_fetcher(old=[series(OLD), other])
        r = run(T - 600, T + 600, fetcher)
        self.assertEqual(r["total"], 470)

    def test_same_shard_two_valid_series_ambiguous(self):
        # two series with owned samples inside the needed range on one shard
        other = series([(T - 60, 7)], {**GW1, "instance": "gw-2"})
        fetcher, _ = make_fetcher(old=[series(OLD), other])
        with self.assertRaises(core.AmbiguousSeries) as ctx:
            run(T - 600, T + 600, fetcher)
        self.assertEqual(ctx.exception.http_status, 422)
        self.assertEqual(ctx.exception.extra["conflicting_labels"],
                         {"instance": ["gw-1", "gw-2"]})
        self.assertEqual(len(ctx.exception.extra["conflicting_series"]), 2)

    def test_cross_shard_label_mismatch_ambiguous(self):
        # baseline from the old shard and readings from the new shard come
        # from different instances: must not silently produce an increase
        old = [series(OLD, {**GW1, "instance": "gw-old"})]
        new = [series(NEW, {**GW1, "instance": "gw-new"})]
        fetcher, _ = make_fetcher(old=old, new=new)
        with self.assertRaises(core.AmbiguousSeries) as ctx:
            run(T - 600, T + 600, fetcher)
        self.assertEqual(ctx.exception.extra["conflicting_labels"],
                         {"instance": ["gw-new", "gw-old"]})

    def test_full_label_set_compared(self):
        # the sides differ only on a label the selector never mentioned;
        # comparison uses the full Prometheus label set, so it still bites
        old = [series(OLD, {**GW1, "dc": "east"})]
        new = [series(NEW, {**GW1, "dc": "west"})]
        fetcher, _ = make_fetcher(old=old, new=new)
        with self.assertRaises(core.AmbiguousSeries) as ctx:
            run(T - 600, T + 600, fetcher)
        self.assertEqual(ctx.exception.extra["conflicting_labels"],
                         {"dc": ["east", "west"]})

    def test_other_shard_without_relevant_samples_no_mismatch(self):
        # new shard was queried (end >= T) but owns no samples in range:
        # the result comes from the old shard alone, no cross-side complaint
        new = [series([(T + 7200, 1)], {**GW1, "instance": "gw-other"})]
        fetcher, calls = make_fetcher(new=new)
        r = run(T - 600, T + 60, fetcher)
        self.assertEqual(r["total"], 260)
        self.assertEqual(sorted(set(calls)), ["new", "old"])
        self.assertEqual(list(r["series"]), ["old"])

    def test_each_shard_fetched_at_most_once(self):
        fetcher, calls = make_fetcher()
        run(T - 600, T + 600, fetcher)
        self.assertEqual(len(calls), 2)
        self.assertEqual(sorted(calls), ["new", "old"])

    def test_new_side_sufficient_old_shard_down(self):
        # baseline and window samples both live on the new side: the old
        # shard being offline must not fail the query
        fetcher, calls = make_fetcher(down=("old",))
        r = run(T + 60, T + 3600, fetcher)
        self.assertEqual(r["total"], 1060)
        self.assertEqual(calls, ["new"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
