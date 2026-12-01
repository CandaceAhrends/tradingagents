"""Settings for the workers, loaded from the .env file the Rust ingester also reads.

The .env path comes from `--env PATH`, else the ENV_FILE variable, else ./.env. Every value is
required except BUCKET_MAP (optional, it overrides BUCKET_SIZE) and BUCKET_SIZE (only needed
when BUCKET_MAP is empty); a missing or invalid value raises SettingsError naming the key.
"""
from __future__ import annotations

import argparse
import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

DEFAULT_ENV_FILE = "./.env"


class SettingsError(ValueError):
    """A .env value is missing or invalid."""


@dataclass(frozen=True, slots=True)
class Settings:
    env_file: Path

    # shared with the ingester
    nats_url: str
    subject_prefix: str
    bucket_size: int | None   # None when BUCKET_MAP is set
    bucket_map: str | None    # raw BUCKET_MAP text; parsed by buckets.py

    # workers only
    stream_name: str
    stream_max_age_hours: float
    consumer_prefix: str
    consumer_max_ack_pending: int
    consumer_ack_wait_sec: float
    fetch_batch: int
    fetch_timeout_ms: int
    metrics_interval_sec: float
    restart_backoff_sec: list[float]
    max_restarts_per_10min: int

    @property
    def fetch_timeout_sec(self) -> float:
        return self.fetch_timeout_ms / 1000


def resolve_env_path(env: str | os.PathLike[str] | None = None) -> Path:
    """--env argument, else ENV_FILE, else ./.env."""
    return Path(env or os.getenv("ENV_FILE") or DEFAULT_ENV_FILE).expanduser()


def add_env_argument(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--env",
        metavar="PATH",
        default=None,
        help=f"path to the .env file (default: $ENV_FILE or {DEFAULT_ENV_FILE})",
    )


# ---- value readers: each names the key in its error ----

def _raw(key: str) -> str | None:
    value = os.getenv(key)
    if value is None:
        return None
    value = value.strip()
    return value or None


def _str(key: str) -> str:
    value = _raw(key)
    if value is None:
        raise SettingsError(f"{key} is missing from the .env file")
    return value


def _int(key: str, minimum: int = 1) -> int:
    text = _str(key)
    try:
        value = int(text)
    except ValueError:
        raise SettingsError(f"{key} must be a whole number, got {text!r}") from None
    if value < minimum:
        raise SettingsError(f"{key} must be >= {minimum}, got {value}")
    return value


def _float(key: str, positive: bool = True) -> float:
    text = _str(key)
    try:
        value = float(text)
    except ValueError:
        raise SettingsError(f"{key} must be a number, got {text!r}") from None
    if positive and not value > 0:
        raise SettingsError(f"{key} must be > 0, got {value}")
    return value


def _float_list(key: str) -> list[float]:
    text = _str(key)
    values: list[float] = []
    for part in text.split(","):
        part = part.strip()
        try:
            value = float(part)
        except ValueError:
            raise SettingsError(f"{key} must be comma-separated numbers, got {text!r}") from None
        if value < 0:
            raise SettingsError(f"{key} values must be >= 0, got {value}")
        values.append(value)
    return values


def _name(key: str) -> str:
    """A NATS subject token or JetStream name: no whitespace, '.', '*', '>' or slashes."""
    value = _str(key)
    if any(c.isspace() or c in ".*>/\\" for c in value):
        raise SettingsError(f"{key} can't contain spaces, '.', '*', '>' or slashes, got {value!r}")
    return value


def _subject_prefix(key: str) -> str:
    value = _str(key)
    tokens = value.split(".")
    if any(not t or any(c.isspace() or c in "*>" for c in t) for t in tokens):
        raise SettingsError(f"{key} must be dot-separated subject tokens without wildcards, got {value!r}")
    return value


def load_settings(env: str | os.PathLike[str] | None = None) -> Settings:
    """Load the .env file (values already in the environment win) and validate every key."""
    path = resolve_env_path(env)
    if not path.is_file():
        raise SettingsError(f".env file not found: {path} (pass --env PATH or set ENV_FILE)")
    load_dotenv(path, override=False)

    nats_url = _str("NATS_URL")
    if not nats_url.startswith(("nats://", "tls://", "ws://", "wss://")):
        raise SettingsError(f"NATS_URL must start with nats://, tls://, ws:// or wss://, got {nats_url!r}")

    bucket_map = _raw("BUCKET_MAP")
    bucket_size = None if bucket_map else _int("BUCKET_SIZE", minimum=1)

    return Settings(
        env_file=path.resolve(),
        nats_url=nats_url,
        subject_prefix=_subject_prefix("SUBJECT_PREFIX"),
        bucket_size=bucket_size,
        bucket_map=bucket_map,
        stream_name=_name("STREAM_NAME"),
        stream_max_age_hours=_float("STREAM_MAX_AGE_HOURS"),
        consumer_prefix=_name("CONSUMER_PREFIX"),
        consumer_max_ack_pending=_int("CONSUMER_MAX_ACK_PENDING"),
        consumer_ack_wait_sec=_float("CONSUMER_ACK_WAIT_SEC"),
        fetch_batch=_int("FETCH_BATCH"),
        fetch_timeout_ms=_int("FETCH_TIMEOUT_MS"),
        metrics_interval_sec=_float("METRICS_INTERVAL_SEC"),
        restart_backoff_sec=_float_list("RESTART_BACKOFF_SEC"),
        max_restarts_per_10min=_int("MAX_RESTARTS_PER_10MIN", minimum=0),
    )
