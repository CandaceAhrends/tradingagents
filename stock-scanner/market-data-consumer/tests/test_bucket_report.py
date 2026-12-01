"""bucket_report: flagging buckets that fall behind, and the suggested BUCKET_MAP."""
from __future__ import annotations

import string
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tools"))

from bucket_report import (  # noqa: E402
    BucketSamples,
    falling_behind,
    letter_loads,
    suggest_map,
    summarize,
)

from workers.buckets import parse_buckets  # noqa: E402

BUCKETS = parse_buckets(None, 3, "trades.raw", "calc")
EVEN = {c: 1_000.0 for c in string.ascii_uppercase}


def test_light_buckets_merge_into_as_few_as_fit() -> None:
    sug = suggest_map(EVEN, target=13_000)
    assert sug.bucket_map == "A-M,N-Z"
    assert [round(v) for _, v in sug.groups] == [13_000, 13_000]
    assert sug.too_hot == []


def test_a_heavy_bucket_is_split() -> None:
    load = dict(EVEN)
    load["A"] = 30_000
    load["B"] = 25_000
    load["C"] = 9_000
    sug = suggest_map(load, target=40_000)
    names = sug.bucket_map.split(",")
    assert names[0] == "A" and names[1].startswith("B-")      # A and B can't share a bucket
    assert all(v <= 40_000 for _, v in sug.groups)


def test_one_letter_over_target_is_flagged_and_kept_alone() -> None:
    load = dict(EVEN)
    load["S"] = 55_000
    sug = suggest_map(load, target=40_000)
    assert "S" in sug.bucket_map.split(",")
    assert sug.too_hot == [("S", 55_000)]


def test_suggested_map_is_valid_for_the_ingester_rules() -> None:
    for target in (500, 3_000, 9_999, 40_000, 1e9):
        sug = suggest_map(EVEN, target)
        parsed = parse_buckets(sug.bucket_map, None, "trades.raw", "calc")   # raises if invalid
        assert "".join(sorted(c for b in parsed for c in b.letters)) == string.ascii_uppercase


def test_letter_loads_use_worker_letter_peaks_or_spread_evenly() -> None:
    ac = BucketSamples()
    ac.add({"events_per_sec": 9_000, "letters_per_sec": {"A": 6_000, "B": 2_000, "C": 1_000}})
    ac.add({"events_per_sec": 8_000, "letters_per_sec": {"A": 7_000, "B": 500, "C": 500}})
    su = BucketSamples()
    su.add({"events_per_sec": 3_000})                      # an older worker without letters
    load = letter_loads(BUCKETS, {"A-C": ac, "S-U": su})
    assert load["A"] == 7_000 and load["B"] == 2_000 and load["C"] == 1_000
    assert load["S"] == load["T"] == load["U"] == 1_000
    assert load["Z"] == 0


def test_falling_behind() -> None:
    assert falling_behind([0, 0, 2, 1, 0, 0], 1000) == (False, "")
    assert falling_behind([0, 50, 1500, 20], 1000)[0]
    assert falling_behind([10, 20, 30, 200, 400, 800], 1000)[0]          # growing
    assert not falling_behind([500, 450, 480, 520, 470, 490], 1000)[0]   # steady, not growing


def test_summarize_flags_over_target_and_behind() -> None:
    hot, slow = BucketSamples(), BucketSamples()
    for v in (30_000, 45_000, 41_000):
        hot.add({"events_per_sec": v, "pending": 0, "latency_ms_p99": 5})
    for p in (0, 900, 2_500):
        slow.add({"events_per_sec": 10_000, "pending": p, "latency_ms_p99": 80})
    rows = {r.name: r for r in summarize(BUCKETS, {"A-C": hot, "M-O": slow}, 40_000, 1_000)}
    assert rows["A-C"].over_target and not rows["A-C"].behind and rows["A-C"].peak == 45_000
    assert rows["M-O"].behind and rows["M-O"].max_pending == 2_500 and rows["M-O"].worst_p99 == 80
    assert rows["Y-Z"].reports == 0 and rows["Y-Z"].avg is None and not rows["Y-Z"].behind
