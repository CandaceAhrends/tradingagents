"""Launcher pieces that don't need child processes: the restart policy and the status table."""
from __future__ import annotations

from workers.buckets import parse_buckets
from workers.launch import Launcher, RestartPolicy

from conftest import base_settings


def test_backoff_delays_go_in_order_then_stay_at_the_last() -> None:
    p = RestartPolicy([1, 2, 5], max_per_window=10)
    delays = []
    for t in range(6):
        delays.append(p.next_delay(float(t)))
        p.record(float(t))
    assert delays == [1, 2, 5, 5, 5, 5]


def test_gives_up_after_max_restarts_in_the_window() -> None:
    p = RestartPolicy([1, 2], max_per_window=3, window=600)
    for t in (0.0, 10.0, 20.0):
        assert p.next_delay(t) is not None
        p.record(t)
    assert p.next_delay(30.0) is None          # a 4th restart within 10 minutes: no


def test_old_restarts_fall_out_of_the_window() -> None:
    p = RestartPolicy([1, 2, 5], max_per_window=2, window=600)
    p.record(0.0)
    p.record(100.0)
    assert p.next_delay(200.0) is None
    assert p.next_delay(601.0) == 2            # the restart at t=0 has aged out
    assert p.next_delay(701.0) == 1            # both have


def test_zero_restarts_allowed_means_never_restart() -> None:
    assert RestartPolicy([1], max_per_window=0).next_delay(0.0) is None


def test_status_table_lists_every_bucket() -> None:
    s = base_settings()
    launcher = Launcher(s, parse_buckets(None, 3, s.subject_prefix, s.consumer_prefix))
    launcher.slots["S-U"].metrics = {"events_per_sec": 6512.4, "pending": 0}
    table = launcher.status_table()
    lines = table.splitlines()
    assert lines[1].split()[:3] == ["bucket", "pid", "state"]
    assert len(lines) == 2 + 10
    su = next(line for line in lines if line.strip().startswith("S-U"))
    assert "6,512" in su and su.split()[-1] == "0"
