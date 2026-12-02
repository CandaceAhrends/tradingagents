"""Downloads one real trading day of per-second bars from Massive so the mock can replay it.

    bin/python build_replay.py                 # the last completed session
    bin/python build_replay.py --date 2026-11-13 --tickers 400

Picks the stocks from Massive's grouped daily bars (the day and the day before): the top
--tickers by share volume plus the day's biggest gainers and losers, all over $5 and not ETFs.
Then pulls each one's 1-second aggregates and writes, under replays/<date>/:

    meta.json     date, previous trading day, tickers, and each ticker's volume before --from
    bars.jsonl.gz one line per second, time-sorted: [t_ms, [[sym, o, h, l, c, v, vw, n], ...]]

massive-socket.py --replay last plays it back over the websocket. A day is only downloaded once.
"""
import argparse
import asyncio
import gzip
import heapq
import json
import os
import shutil
import sys
import tempfile
import time
from datetime import date, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import httpx
from dotenv import load_dotenv

HERE = Path(__file__).resolve().parent
# The API key lives in the Rust feed's .env; a mock/.env can override it.
load_dotenv(HERE / ".env")
load_dotenv(HERE.parent / "rust-massive-socket" / ".env")

API = "https://api.massive.com"
NY = ZoneInfo("America/New_York")
REPLAY_DIR = HERE / "replays"
EXCLUDED_TYPES = ("ETF", "ETN", "ETV", "ETS")   # same list the Rust feed drops


def client() -> httpx.AsyncClient:
    key = os.getenv("MASSIVE_API_KEY")
    if not key:
        sys.exit("MASSIVE_API_KEY is not set (looked in mock/.env and rust-massive-socket/.env)")
    return httpx.AsyncClient(base_url=API, headers={"Authorization": f"Bearer {key}"}, timeout=60)


async def get(http: httpx.AsyncClient, url: str, **params) -> dict:
    """GET with retries for rate limits and blips."""
    for attempt in range(6):
        try:
            r = await http.get(url, params=params or None)
            if r.status_code == 429 or r.status_code >= 500:
                raise httpx.HTTPStatusError(f"HTTP {r.status_code}", request=r.request, response=r)
            r.raise_for_status()
            return r.json()
        except (httpx.HTTPStatusError, httpx.TransportError) as e:
            if isinstance(e, httpx.HTTPStatusError) and e.response.status_code < 500 and e.response.status_code != 429:
                raise
            await asyncio.sleep(min(30, 2 ** attempt))
    raise RuntimeError(f"giving up on {url}")


async def grouped(http, day: date) -> dict[str, dict]:
    j = await get(http, f"/v2/aggs/grouped/locale/us/market/stocks/{day}", adjusted="true")
    return {r["T"]: r for r in j.get("results") or []}


async def session_before(http, day: date, include_day: bool) -> tuple[date, dict]:
    """The latest day with grouped bars, starting at `day` (if include_day) and walking back."""
    d = day if include_day else day - timedelta(days=1)
    for _ in range(12):
        if d.weekday() < 5:
            g = await grouped(http, d)
            if g:
                return d, g
        d -= timedelta(days=1)
    raise RuntimeError(f"no trading day found before {day}")


async def etf_symbols(http) -> set[str]:
    out: set[str] = set()
    for ty in EXCLUDED_TYPES:
        url = f"/v3/reference/tickers?type={ty}&market=stocks&active=true&limit=1000"
        for _ in range(50):
            j = await get(http, url)
            out.update(r["ticker"] for r in j.get("results") or [])
            url = j.get("next_url")
            if not url:
                break
    return out


def pick_tickers(day_bars: dict, prev_bars: dict, etfs: set[str], n_volume: int, n_movers: int,
                 min_close: float, min_mover_volume: float) -> tuple[list[str], dict]:
    ok = {s: b for s, b in day_bars.items() if b.get("c", 0) > min_close and s not in etfs}
    by_volume = sorted(ok, key=lambda s: ok[s]["v"], reverse=True)[:n_volume]
    pct = {s: (b["c"] - prev_bars[s]["c"]) / prev_bars[s]["c"] * 100
           for s, b in ok.items()
           if s in prev_bars and prev_bars[s].get("c") and b["v"] >= min_mover_volume}
    ranked = sorted(pct, key=pct.get)
    losers, gainers = ranked[:n_movers], ranked[::-1][:n_movers]
    picked = list(dict.fromkeys(by_volume + gainers + losers))
    why = {"volume": len(by_volume), "gainers": gainers[:5], "losers": losers[:5]}
    return picked, why


async def second_bars(http, sym: str, day: date) -> list[dict]:
    url = f"/v2/aggs/ticker/{sym}/range/1/second/{day}/{day}?adjusted=true&sort=asc&limit=50000"
    bars: list[dict] = []
    for _ in range(10):
        j = await get(http, url)
        bars.extend(j.get("results") or [])
        url = j.get("next_url")
        if not url:
            break
    return bars


def et_ms(day: date, hhmm: str) -> int:
    h, m = map(int, hhmm.split(":"))
    return int(datetime(day.year, day.month, day.day, h, m, tzinfo=NY).timestamp() * 1000)


def r4(x) -> float:
    return round(float(x), 4)


async def build(args):
    async with client() as http:
        today = datetime.now(NY).date()
        if args.date == "last":
            # Today counts once its session is over and the bars have settled.
            done_today = datetime.now(NY).hour >= 20
            day, day_bars = await session_before(http, today, include_day=done_today)
        else:
            day = date.fromisoformat(args.date)
            day_bars = await grouped(http, day)
            if not day_bars:
                sys.exit(f"No grouped bars for {day}: not a trading day, or not published yet")
        prev_day, prev_bars = await session_before(http, day, include_day=False)

        out_dir = REPLAY_DIR / str(day)
        if (out_dir / "meta.json").exists() and not args.force:
            print(f"{out_dir} already exists (use --force to rebuild)")
            return out_dir

        print(f"Session {day} (previous {prev_day}): {len(day_bars)} tickers in grouped bars")
        etfs = await etf_symbols(http)
        tickers, why = pick_tickers(day_bars, prev_bars, etfs, args.tickers, args.movers,
                                    args.min_close, args.min_mover_volume)
        print(f"Replaying {len(tickers)} tickers: top {why['volume']} by volume, "
              f"gainers {why['gainers']}..., losers {why['losers']}...")

        start_ms, end_ms = et_ms(day, args.from_), et_ms(day, "16:00")
        tmp = Path(tempfile.mkdtemp(prefix="replay-", dir=REPLAY_DIR if REPLAY_DIR.exists() else None))
        pre: dict[str, dict] = {}
        sem = asyncio.Semaphore(args.concurrency)
        done = 0
        t0 = time.time()

        async def fetch(sym: str):
            nonlocal done
            async with sem:
                bars = await second_bars(http, sym, day)
            # Volume before the replay window only seeds the day totals; the bars inside it get replayed.
            vol = dollars = 0.0
            open_ = None
            lines = []
            for b in bars:
                t = b["t"]
                if t < start_ms:
                    vol += b.get("v", 0)
                    dollars += b.get("v", 0) * b.get("vw", b["c"])
                    continue
                if t >= end_ms:
                    break
                if open_ is None and t >= et_ms(day, "09:30"):
                    open_ = b["o"]
                lines.append(f'{t}\t{json.dumps([sym, r4(b["o"]), r4(b["h"]), r4(b["l"]), r4(b["c"]), round(b.get("v", 0)), r4(b.get("vw", b["c"])), b.get("n", 0)])}\n')
            (tmp / f"{sym.replace('/', '_')}.tsv").write_text("".join(lines))
            pre[sym] = {"volume": round(vol), "dollar_volume": round(dollars, 2), "open": open_,
                        "prev_close": prev_bars.get(sym, {}).get("c"), "bars": len(lines)}
            done += 1
            if done % 50 == 0 or done == len(tickers):
                print(f"  {done}/{len(tickers)} tickers ({time.time() - t0:.0f}s)", flush=True)

        await asyncio.gather(*(fetch(s) for s in tickers))

    # Merge the per-ticker files (each already time-sorted) into one line per second.
    REPLAY_DIR.mkdir(exist_ok=True)
    out_dir.mkdir(parents=True, exist_ok=True)
    files = [open(p) for p in sorted(tmp.glob("*.tsv"))]
    seconds = bars_total = 0
    try:
        merged = heapq.merge(*files, key=lambda line: int(line.split("\t", 1)[0]))
        with gzip.open(out_dir / "bars.jsonl.gz", "wt", compresslevel=6) as out:
            cur_t, cur = None, []
            for line in merged:
                t_str, bar = line.rstrip("\n").split("\t", 1)
                t = int(t_str)
                if t != cur_t and cur:
                    out.write(f'[{cur_t},[{",".join(cur)}]]\n')
                    seconds += 1
                    cur = []
                cur_t = t
                cur.append(bar)
                bars_total += 1
            if cur:
                out.write(f'[{cur_t},[{",".join(cur)}]]\n')
                seconds += 1
    finally:
        for f in files:
            f.close()
        shutil.rmtree(tmp, ignore_errors=True)

    meta = {
        "date": str(day), "prev_date": str(prev_day), "from": args.from_, "to": "16:00",
        "start_ms": start_ms, "end_ms": end_ms, "built_at": datetime.now(NY).isoformat(timespec="seconds"),
        "seconds": seconds, "bars": bars_total, "tickers": pre,
    }
    (out_dir / "meta.json").write_text(json.dumps(meta, indent=1))
    size = (out_dir / "bars.jsonl.gz").stat().st_size / 1e6
    print(f"Wrote {out_dir}: {bars_total:,} bars over {seconds:,} seconds, {size:.0f} MB")
    return out_dir


if __name__ == "__main__":
    p = argparse.ArgumentParser(description="Download a trading day of 1-second bars for the mock replay")
    p.add_argument("--date", default="last", help="YYYY-MM-DD, or 'last' for the last completed session")
    p.add_argument("--tickers", type=int, default=400, help="top N stocks by share volume")
    p.add_argument("--movers", type=int, default=50, help="also the top N gainers and N losers")
    p.add_argument("--min-close", type=float, default=5.0)
    p.add_argument("--min-mover-volume", type=float, default=500_000,
                   help="gainers/losers need at least this many shares traded")
    p.add_argument("--from", dest="from_", default="09:00",
                   help="first second (ET) kept for replay; earlier volume only seeds day totals")
    p.add_argument("--concurrency", type=int, default=8)
    p.add_argument("--force", action="store_true", help="rebuild even if the day is already downloaded")
    asyncio.run(build(p.parse_args()))
