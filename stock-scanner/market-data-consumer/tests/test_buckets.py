"""Bucket parsing must give the same buckets as the Rust ingester for the same .env."""
from __future__ import annotations

from pathlib import Path

import pytest

from workers.buckets import OTHER, Bucket, BucketError, bucket_for_symbol, load_buckets, parse_buckets
from workers.config import SettingsError, load_settings

EXAMPLE_ENV = Path(__file__).resolve().parents[1] / ".env.example"
ENV_KEYS = ["BUCKET_MAP", "BUCKET_SIZE", "SUBJECT_PREFIX", "CONSUMER_PREFIX", "ENV_FILE"]


def names(buckets: list[Bucket]) -> list[str]:
    return [b.name for b in buckets]


def by_size(size: int) -> list[Bucket]:
    return parse_buckets(None, size, "trades.raw", "calc")


def by_map(bucket_map: str) -> list[Bucket]:
    return parse_buckets(bucket_map, None, "trades.raw", "calc")


# ---------- BUCKET_SIZE ----------

@pytest.mark.parametrize(
    ("size", "expected"),
    [
        (1, [*"ABCDEFGHIJKLMNOPQRSTUVWXYZ", OTHER]),
        (3, ["A-C", "D-F", "G-I", "J-L", "M-O", "P-R", "S-U", "V-X", "Y-Z", OTHER]),
        (5, ["A-E", "F-J", "K-O", "P-T", "U-Y", "Z", OTHER]),
        (26, ["A-Z", OTHER]),
        (100, ["A-Z", OTHER]),
        (255, ["A-Z", OTHER]),
    ],
)
def test_bucket_size_names(size: int, expected: list[str]) -> None:
    assert names(by_size(size)) == expected


def test_bucket_size_letters_cover_a_to_z_once() -> None:
    buckets = by_size(3)
    letters = [c for b in buckets for c in sorted(b.letters)]
    assert letters == list("ABCDEFGHIJKLMNOPQRSTUVWXYZ")
    assert buckets[0].letters == frozenset("ABC")
    assert buckets[-2].letters == frozenset("YZ")


@pytest.mark.parametrize("size", [0, -1, 256])
def test_bucket_size_out_of_range(size: int) -> None:
    # The ingester reads BUCKET_SIZE as a u8 and rejects 0.
    with pytest.raises(BucketError, match="BUCKET_SIZE"):
        by_size(size)


# ---------- BUCKET_MAP ----------

def test_bucket_map_singles_ranges_lowercase_and_spaces() -> None:
    buckets = by_map(" a , b-c,D-F, g-l ,M,N,o-r,S,T,U-z ")
    assert names(buckets) == ["A", "B-C", "D-F", "G-L", "M", "N", "O-R", "S", "T", "U-Z", OTHER]
    assert buckets[1].letters == frozenset("BC")
    assert buckets[-2].letters == frozenset("UVWXYZ")


def test_bucket_map_keeps_its_own_order() -> None:
    assert names(by_map("N-Z,A-M")) == ["N-Z", "A-M", OTHER]


def test_one_letter_range_is_named_as_a_single() -> None:
    assert names(by_map("A-C,D-D,E-Z")) == ["A-C", "D", "E-Z", OTHER]


def test_bucket_map_wins_over_bucket_size() -> None:
    assert names(parse_buckets("A-M,N-Z", 3, "trades.raw", "calc")) == ["A-M", "N-Z", OTHER]


def test_blank_bucket_map_falls_back_to_size() -> None:
    assert names(parse_buckets("   ", 13, "trades.raw", "calc")) == ["A-M", "N-Z", OTHER]


@pytest.mark.parametrize(
    ("bucket_map", "message"),
    [
        ("A-C,C-Z", "letter C in two buckets"),
        ("A-Z,M", "letter M in two buckets"),
        ("A-C,E-Z", "letter D not assigned"),
        ("A-Y", "letter Z not assigned"),
        ("A-,B-Z", "bad BUCKET_MAP entry"),
        ("AB,C-Z", "bad BUCKET_MAP entry"),
        ("A,,B-Z", "bad BUCKET_MAP entry"),   # empty entry
        ("A - C,D-Z", "bad BUCKET_MAP entry"),  # spaces inside an entry
        ("A,B-Z,", "bad BUCKET_MAP entry"),   # trailing comma
        ("A:C,D-Z", "bad BUCKET_MAP entry"),
        ("É,A-Z", "bad BUCKET_MAP entry"),    # not one ASCII byte
        ("C-A,D-Z", "bad bucket range C-A"),
        ("1-Z", "bad bucket range 1-Z"),
        ("A-C,D-F,G-Z,*", "bad bucket range"),
    ],
)
def test_bucket_map_errors(bucket_map: str, message: str) -> None:
    with pytest.raises(BucketError, match=message):
        by_map(bucket_map)


# ---------- OTHER, subjects, consumers ----------

@pytest.mark.parametrize("buckets", [by_size(1), by_size(3), by_size(26), by_map("A,B-Z")])
def test_other_is_always_last(buckets: list[Bucket]) -> None:
    assert buckets[-1].name == OTHER
    assert buckets[-1].letters == frozenset()
    assert [b.name for b in buckets].count(OTHER) == 1


def test_subject_and_consumer_names() -> None:
    buckets = parse_buckets("A,B-Z", None, "trades.raw", "calc")
    assert [(b.subject, b.consumer) for b in buckets] == [
        ("trades.raw.A", "calc-A"),
        ("trades.raw.B-Z", "calc-B-Z"),
        ("trades.raw.OTHER", "calc-OTHER"),
    ]


def test_buckets_are_frozen() -> None:
    with pytest.raises(AttributeError):
        by_size(3)[0].name = "X"  # type: ignore[misc]


# ---------- bucket_for_symbol (the ingester's routing) ----------

@pytest.mark.parametrize(
    ("sym", "expected"),
    [
        ("AAPL", "A-C"),
        ("BRK.B", "A-C"),
        ("NVDA", "M-O"),
        ("SPY", "S-U"),
        ("TSLA", "S-U"),
        ("ZS", "Y-Z"),
        ("1ABC", OTHER),
        ("", OTHER),
        (None, OTHER),
        # The ingester only routes an uppercase first byte; Massive symbols are uppercase.
        ("brk.b", OTHER),
        ("$SPX", OTHER),
    ],
)
def test_bucket_for_symbol(sym: str | None, expected: str) -> None:
    assert bucket_for_symbol(sym, by_size(3)).name == expected


def test_bucket_for_symbol_with_a_map() -> None:
    buckets = by_map("A,B-C,D-F,G-L,M,N,O-R,S,T,U-Z")
    assert bucket_for_symbol("SPY", buckets).name == "S"
    assert bucket_for_symbol("TSLA", buckets).name == "T"
    assert bucket_for_symbol("MSFT", buckets).name == "M"
    assert bucket_for_symbol("BRK.B", buckets).name == "B-C"


# ---------- load_buckets from the .env ----------

@pytest.fixture
def clean_env(monkeypatch: pytest.MonkeyPatch) -> pytest.MonkeyPatch:
    for key in ENV_KEYS:
        monkeypatch.delenv(key, raising=False)
    return monkeypatch


def write_env(tmp_path: Path, **overrides: str | None) -> Path:
    lines = []
    for line in EXAMPLE_ENV.read_text().splitlines():
        key = line.split("=", 1)[0].strip()
        if key in overrides:
            continue
        lines.append(line)
    lines += [f"{k}={v}" for k, v in overrides.items() if v is not None]
    path = tmp_path / ".env"
    path.write_text("\n".join(lines) + "\n")
    return path


def test_load_buckets_from_example_env(clean_env: pytest.MonkeyPatch) -> None:
    buckets = load_buckets(load_settings(EXAMPLE_ENV))
    assert names(buckets) == ["A-C", "D-F", "G-I", "J-L", "M-O", "P-R", "S-U", "V-X", "Y-Z", OTHER]
    assert buckets[0].subject == "trades.raw.A-C"
    assert buckets[0].consumer == "calc-A-C"


def test_load_buckets_bucket_map_in_env(clean_env: pytest.MonkeyPatch, tmp_path: Path) -> None:
    env = write_env(tmp_path, BUCKET_MAP="a-m, n-z", CONSUMER_PREFIX="w")
    buckets = load_buckets(load_settings(env))
    assert [b.consumer for b in buckets] == ["w-A-M", "w-N-Z", "w-OTHER"]


def test_bucket_size_zero_in_env_is_rejected(clean_env: pytest.MonkeyPatch, tmp_path: Path) -> None:
    env = write_env(tmp_path, BUCKET_SIZE="0")
    with pytest.raises(SettingsError, match="BUCKET_SIZE"):
        load_settings(env)


def test_bad_bucket_map_in_env_is_rejected(clean_env: pytest.MonkeyPatch, tmp_path: Path) -> None:
    env = write_env(tmp_path, BUCKET_MAP="A-C,C-Z")
    with pytest.raises(BucketError, match="letter C in two buckets"):
        load_buckets(load_settings(env))
