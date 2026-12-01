"""Bucket-map parsing, with exactly the same rules as the Rust ingester
(`buckets_from_env` and `Config::bucket_of` in rust-massive-socket/src/top-by-vol-socket.rs).

The ingester publishes each event to `{SUBJECT_PREFIX}.{bucket}` by the first byte of its `sym`,
so a worker only reads the right events if both sides build the same bucket list from the
same .env:

* BUCKET_MAP, when set and not blank, wins. Comma-separated entries, each trimmed, either one
  letter `A` or a range `A-C` (exactly three ASCII bytes). Lowercase is accepted and uppercased.
* Otherwise BUCKET_SIZE letters per bucket (1-255, the Rust side reads it as a u8), stepping
  through A-Z; the last bucket stops at Z.
* Every letter A-Z must be in exactly one bucket. Names are `A` or `A-C`; `OTHER` is always
  added last, for symbols that don't start with an uppercase A-Z letter and for status messages.
"""
from __future__ import annotations

import string
from dataclasses import dataclass

from workers.config import Settings

OTHER = "OTHER"
LETTERS = string.ascii_uppercase
MAX_BUCKET_SIZE = 255  # the ingester parses BUCKET_SIZE as a u8


class BucketError(ValueError):
    """The bucket map is invalid (the ingester would refuse to start with it too)."""


@dataclass(frozen=True, slots=True)
class Bucket:
    name: str                 # "A", "A-C" or "OTHER"
    letters: frozenset[str]   # uppercase first letters routed here; empty for OTHER
    subject: str              # f"{SUBJECT_PREFIX}.{name}"
    consumer: str             # f"{CONSUMER_PREFIX}-{name}"


def _map_ranges(bucket_map: str) -> list[tuple[str, str]]:
    ranges: list[tuple[str, str]] = []
    for raw in bucket_map.split(","):
        entry = raw.strip()
        # The Rust side matches on bytes: [a] or [a, '-', b]. Non-ASCII letters are 2+ bytes.
        if entry.isascii() and len(entry) == 1:
            ranges.append((entry, entry))
        elif entry.isascii() and len(entry) == 3 and entry[1] == "-":
            ranges.append((entry[0], entry[2]))
        else:
            raise BucketError(f"bad BUCKET_MAP entry: {entry!r}")
    return ranges


def _size_ranges(bucket_size: int) -> list[tuple[str, str]]:
    if not 1 <= bucket_size <= MAX_BUCKET_SIZE:
        raise BucketError(f"BUCKET_SIZE must be between 1 and {MAX_BUCKET_SIZE}, got {bucket_size}")
    return [
        (LETTERS[i], LETTERS[min(i + bucket_size - 1, len(LETTERS) - 1)])
        for i in range(0, len(LETTERS), bucket_size)
    ]


def parse_buckets(
    bucket_map: str | None,
    bucket_size: int | None,
    subject_prefix: str,
    consumer_prefix: str,
) -> list[Bucket]:
    """The ordered bucket list, OTHER last. Raises BucketError for an invalid map."""
    if bucket_map is not None and bucket_map.strip():
        ranges = _map_ranges(bucket_map)
    elif bucket_size is not None:
        ranges = _size_ranges(bucket_size)
    else:
        raise BucketError("set BUCKET_MAP or BUCKET_SIZE")

    owner: dict[str, str] = {}
    names_letters: list[tuple[str, frozenset[str]]] = []
    for first, last in ranges:
        a, b = first.upper(), last.upper()
        if not (a in LETTERS and b in LETTERS and a <= b):
            raise BucketError(f"bad bucket range {a}-{b}")
        name = a if a == b else f"{a}-{b}"
        letters = frozenset(LETTERS[LETTERS.index(a): LETTERS.index(b) + 1])
        for c in sorted(letters):
            if c in owner:
                raise BucketError(f"letter {c} in two buckets")
            owner[c] = name
        names_letters.append((name, letters))

    missing = [c for c in LETTERS if c not in owner]
    if missing:
        raise BucketError(f"letter {missing[0]} not assigned to any bucket")

    names_letters.append((OTHER, frozenset()))
    return [
        Bucket(
            name=name,
            letters=letters,
            subject=f"{subject_prefix}.{name}",
            consumer=f"{consumer_prefix}-{name}",
        )
        for name, letters in names_letters
    ]


def load_buckets(settings: Settings) -> list[Bucket]:
    """The bucket list for these settings, in the ingester's order, OTHER last."""
    return parse_buckets(
        settings.bucket_map,
        settings.bucket_size,
        settings.subject_prefix,
        settings.consumer_prefix,
    )


def bucket_for_symbol(sym: str | None, buckets: list[Bucket]) -> Bucket:
    """The bucket the ingester publishes this symbol to (used by tests and tools).

    Like the Rust side, only the first character counts and it must be an uppercase ASCII
    letter; anything else (lowercase, digits, empty or missing sym) goes to OTHER."""
    first = sym[0] if sym else ""
    if first in LETTERS:
        for bucket in buckets:
            if first in bucket.letters:
                return bucket
    other = buckets[-1]
    if other.name != OTHER:
        raise BucketError("bucket list has no OTHER bucket at the end")
    return other
