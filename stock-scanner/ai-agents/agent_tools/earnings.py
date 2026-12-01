import asyncio
import json
import os
import time
from datetime import date
import httpx
from bs4 import BeautifulSoup

# SEC requires a User-Agent formatted as "AppName ContactEmail" (10 req/sec max)
SEC_USER_AGENT = os.getenv(
    "SEC_USER_AGENT", "StockScannerAgent/1.0 (contact@yourdomain.com)")
SEC_HEADERS = {
    "User-Agent": SEC_USER_AGENT,
    "Accept-Encoding": "gzip, deflate",
}

_CIK_CACHE: dict[str, str] = {}
_CIK_CACHE_TS: float = 0.0
_CIK_TTL_SECONDS = 86400  # Refresh ticker -> CIK map once per day

# Common US-GAAP fallback tags across companies
REVENUE_TAGS = [
    "RevenueFromContractWithCustomerExcludingAssessedTax",
    "Revenues",
    "SalesRevenueNet",
    "RevenueFromContractWithCustomerIncludingAssessedTax",
]
NET_INCOME_TAGS = [
    "NetIncomeLoss",
    "ProfitLoss",
]
EPS_DILUTED_TAGS = [
    "EarningsPerShareDiluted",
]


async def _get_cik(client: httpx.AsyncClient, sym: str) -> str | None:
    """Resolve ticker symbol to zero-padded 10-digit SEC CIK."""
    global _CIK_CACHE, _CIK_CACHE_TS
    now = time.time()
    if not _CIK_CACHE or (now - _CIK_CACHE_TS) > _CIK_TTL_SECONDS:
        resp = await client.get(
            "https://www.sec.gov/files/company_tickers.json",
            headers=SEC_HEADERS,
        )
        resp.raise_for_status()
        _CIK_CACHE = {
            item["ticker"].upper(): str(item["cik_str"]).zfill(10)
            for item in resp.json().values()
        }
        _CIK_CACHE_TS = now
    return _CIK_CACHE.get(sym.upper())


def _days_between(start: str, end: str) -> int:
    return (date.fromisoformat(end) - date.fromisoformat(start)).days


def _extract_latest_periods(
    us_gaap: dict,
    candidate_tags: list[str],
    unit: str,
    limit: int = 4,
) -> list[dict]:
    """Pull the most recent 10-Q/10-K reported values, deduplicated by period end date.

    Companies switch tags over the years (NVDA moved from RevenueFromContractWithCustomer... to
    Revenues), so every candidate is read and the one with the newest data wins.
    """
    best: list[dict] = []
    for tag in candidate_tags:
        entries = us_gaap.get(tag, {}).get("units", {}).get(unit, [])
        if not entries:
            continue

        # Keep only 10-Q and 10-K filings; deduplicate by period 'end' keeping the latest 'filed'
        by_end: dict[str, dict] = {}
        for row in entries:
            form = row.get("form")
            if form not in ("10-Q", "10-K"):
                continue
            # On 10-K filings, skip single-quarter rows if full-year ('FY') is present
            if form == "10-K" and row.get("fp") not in ("FY", None):
                continue

            end_date = row.get("end")
            if not end_date:
                continue
            # 10-Qs report both the quarter and the year-to-date total with the same end date;
            # keep only the ~3-month figure so Q2/Q3 aren't 6- or 9-month sums.
            if form == "10-Q" and row.get("start") and _days_between(row["start"], end_date) > 100:
                continue
            # 10-Ks also carry quarterly comparatives tagged FY; keep only full-year figures.
            if form == "10-K" and row.get("start") and _days_between(row["start"], end_date) < 300:
                continue
            prev = by_end.get(end_date)
            if prev is None or row.get("filed", "") > prev.get("filed", ""):
                by_end[end_date] = {
                    "period_end": end_date,
                    # fp describes the filing, and later filings repeat earlier periods,
                    # so the label comes from the first filing that reported this period.
                    "fiscal_period": prev["fiscal_period"] if prev and prev["first_filed"] < row.get("filed", "") else row.get("fp"),
                    "first_filed": min(prev["first_filed"], row.get("filed", "")) if prev else row.get("filed", ""),
                    "form": form,
                    "filed": row.get("filed"),
                    "val": row.get("val"),
                }
            elif row.get("filed", "") < prev["first_filed"]:
                prev["fiscal_period"], prev["first_filed"] = row.get("fp"), row.get("filed", "")

        if by_end:
            sorted_periods = sorted(
                by_end.values(), key=lambda x: x["period_end"], reverse=True)[:limit]
            for p in sorted_periods:
                p.pop("first_filed", None)
            if not best or sorted_periods[0]["period_end"] > best[0]["period_end"]:
                best = sorted_periods

    return best


def _clean_edgar_html(html: str, max_chars: int = 12000) -> str:
    """Strip EDGAR boilerplate/CSS and format tables cleanly for an LLM."""
    soup = BeautifulSoup(html, "html.parser")

    for tag in soup(["script", "style", "head", "meta", "link"]):
        tag.decompose()
    for hidden in soup.find_all(style=lambda s: s and "display:none" in s.replace(" ", "").lower()):
        hidden.decompose()

    for tr in soup.find_all("tr"):
        cells = [td.get_text(" ", strip=True)
                             for td in tr.find_all(["td", "th"])]
        cells = [c for c in cells if c]
        if cells:
            tr.replace_with(" | ".join(cells) + "\n")

    lines = [line.strip() for line in soup.get_text("\n").splitlines()]
    cleaned = "\n".join(line for line in lines if line)

    if len(cleaned) > max_chars:
        cleaned = cleaned[:max_chars] + \
            "\n\n[...truncated; GAAP financial tables omitted...]"
    return cleaned


async def _fetch_xbrl_financials(client: httpx.AsyncClient, cik: str) -> dict:
    """Fetch structured Revenue, Net Income, and Diluted EPS from SEC companyfacts."""
    url = f"https://data.sec.gov/api/xbrl/companyfacts/CIK{cik}.json"
    resp = await client.get(url, headers=SEC_HEADERS)
    if resp.status_code == 404:
        return {"revenue": [], "net_income": [], "eps_diluted": []}
    resp.raise_for_status()

    us_gaap = resp.json().get("facts", {}).get("us-gaap", {})
    return {
        "revenue": _extract_latest_periods(us_gaap, REVENUE_TAGS, "USD"),
        "net_income": _extract_latest_periods(us_gaap, NET_INCOME_TAGS, "USD"),
        "eps_diluted": _extract_latest_periods(us_gaap, EPS_DILUTED_TAGS, "USD/shares"),
    }


async def _fetch_latest_earnings_release(client: httpx.AsyncClient, cik: str) -> dict | None:
    """Text of the latest earnings press release: the newest 8-K filed under Item 2.02
    (Results of Operations), using its EX-99.x exhibit, or the main document if there is none."""
    resp = await client.get(f"https://data.sec.gov/submissions/CIK{cik}.json", headers=SEC_HEADERS)
    resp.raise_for_status()
    recent = resp.json().get("filings", {}).get("recent", {})
    forms = recent.get("form", [])
    items = recent.get("items", [])
    accessions = recent.get("accessionNumber", [])
    filed = recent.get("filingDate", [])
    primary = recent.get("primaryDocument", [])

    for i, form in enumerate(forms):
        if form != "8-K" or "2.02" not in (items[i] if i < len(items) else ""):
            continue
        acc = accessions[i]
        base = f"https://www.sec.gov/Archives/edgar/data/{int(cik)}/{acc.replace('-', '')}"

        # The filing index lists every document with its type; the press release is EX-99.1.
        doc_url = f"{base}/{primary[i]}"
        idx = await client.get(f"{base}/{acc}-index.htm", headers=SEC_HEADERS)
        if idx.status_code == 200:
            for row in BeautifulSoup(idx.text, "html.parser").select("table.tableFile tr"):
                cells = row.find_all("td")
                link = row.find("a")
                if len(cells) >= 4 and link and cells[3].get_text(strip=True).upper().startswith("EX-99"):
                    doc_url = "https://www.sec.gov" + link["href"].replace("/ix?doc=", "")
                    break

        doc = await client.get(doc_url, headers=SEC_HEADERS)
        doc.raise_for_status()
        return {"filed": filed[i], "url": doc_url, "text": _clean_edgar_html(doc.text)}
    return None


# Filings change at most a few times a quarter; keep SEC traffic (10 req/s limit) low.
_REPORT_CACHE: dict[tuple[str, bool], tuple[float, str]] = {}
_REPORT_TTL_SECONDS = 6 * 3600


async def get_earnings_report(ticker: str, include_press_release: bool = True) -> str:
    """
    Get a company's reported financials from SEC EDGAR for in-depth fundamental analysis:
    revenue, net income and diluted EPS for the latest four reporting periods (10-Q quarters
    and 10-K full years), plus the text of the most recent earnings press release (8-K
    Item 2.02), which usually includes guidance and management commentary.

    Args:
        ticker: Stock ticker symbol, for example NVDA
        include_press_release: Include the latest earnings press release text (longer)

    Returns:
        JSON string with the financials and the press release, or an error message
    """
    ticker = ticker.strip().upper()
    key = (ticker, bool(include_press_release))
    cached = _REPORT_CACHE.get(key)
    if cached and time.time() - cached[0] < _REPORT_TTL_SECONDS:
        return cached[1]

    try:
        async with httpx.AsyncClient(timeout=20.0, follow_redirects=True) as client:
            cik = await _get_cik(client, ticker)
            if cik is None:
                return json.dumps({"status": "error", "message": f"{ticker} has no SEC filings (no CIK found)"})
            if include_press_release:
                financials, release = await asyncio.gather(
                    _fetch_xbrl_financials(client, cik),
                    _fetch_latest_earnings_release(client, cik),
                )
            else:
                financials, release = await _fetch_xbrl_financials(client, cik), None
    except httpx.HTTPStatusError as e:
        return json.dumps({"status": "error", "message": f"SEC returned HTTP {e.response.status_code}"})
    except httpx.RequestError as e:
        return json.dumps({"status": "error", "message": f"SEC request failed: {type(e).__name__}"})

    result = json.dumps({
        "status": "success",
        "ticker": ticker,
        "cik": cik,
        "financials": financials,     # newest first; val is USD (EPS: USD per share)
        "latest_earnings_release": release,
    })
    _REPORT_CACHE[key] = (time.time(), result)
    return result
