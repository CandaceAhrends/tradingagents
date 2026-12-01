"""
Paper trading, in memory only. Nothing is saved to disk and nothing goes to a broker.

Works like the position side of ToS Active Trader / Webull paper trading:
  - BUY and SELL at the current price, for any ticker. Selling with no position opens a short.
    Buying back a short covers it. An order bigger than the position flips it (long -> short or
    short -> long), the way ToS fills it: the closing part realizes P&L, the rest opens the new side.
  - Each ticker keeps its own position, average price, open P&L and day P&L.
  - A global P&L adds every ticker together.

    P&L Open = (mark - average price) x shares (negative shares for a short)
    P&L Day  = P&L closed today + P&L Open

Prices come from whoever calls mark() (the chart sends the price of the ticker on screen, and the
UI server sends the scanner's last price for the other tickers you hold).

The class keeps the names from Candy's first sketch: Trade, Execute, makeTrade, modifyTrade,
calculatePnL.
"""

from __future__ import annotations

import itertools
import threading
import time
from dataclasses import asdict, dataclass, field
from datetime import datetime
from zoneinfo import ZoneInfo

ET = ZoneInfo("America/New_York")
LONG = "long"
SHORT = "short"


def _et_day(ts: float) -> str:
    return datetime.fromtimestamp(ts, ET).strftime("%Y-%m-%d")


@dataclass
class Trade:
    """One fill. side is BUY or SELL; direction says what the fill did to the position."""

    ticker: str
    side: str  # "BUY" | "SELL"
    shares: int
    price: float
    id: int = 0
    at: float = field(default_factory=time.time)
    direction: str = ""  # long | short: the side of the position after this fill ("" = flat)
    realized: float = 0.0  # P&L this fill closed

    @property
    def amt(self) -> float:
        """Dollar amount of the fill."""
        return self.shares * self.price


@dataclass
class Position:
    ticker: str
    shares: int = 0  # + long, - short, 0 flat
    avg_price: float = 0.0
    realized_day: float = 0.0  # closed P&L today
    mark: float | None = None
    marked_at: float | None = None

    @property
    def direction(self) -> str:
        return LONG if self.shares > 0 else SHORT if self.shares < 0 else ""

    @property
    def open_pnl(self) -> float:
        if not self.shares or self.mark is None:
            return 0.0
        return (self.mark - self.avg_price) * self.shares

    @property
    def day_pnl(self) -> float:
        return self.realized_day + self.open_pnl

    def view(self) -> dict:
        return {
            "ticker": self.ticker,
            "shares": self.shares,
            "direction": self.direction,
            "avg_price": round(self.avg_price, 4),
            "mark": self.mark,
            "marked_at": self.marked_at,
            "open_pnl": round(self.open_pnl, 2) + 0.0,
            "realized_day": round(self.realized_day, 2),
            "day_pnl": round(self.day_pnl, 2),
            "market_value": round(self.shares * (self.mark if self.mark is not None else self.avg_price), 2),
        }


class Execute:
    """The paper account: every fill, one position per ticker, and the P&L for each and in total."""

    def __init__(self):
        self.trades: list[Trade] = []
        self.positions: dict[str, Position] = {}
        self.marks: dict[str, tuple[float, float]] = {}  # ticker -> (price, time)
        self.dailyPnL: float = 0.0  # global P&L Day, kept current by calculatePnL()
        self.tradePnL: float = 0.0  # global P&L Open
        self.currentTrade: Trade | None = None  # the last fill
        self.day = _et_day(time.time())
        self._ids = itertools.count(1)
        self._lock = threading.RLock()

    # ------------------------------------------------------------------ prices
    def mark(self, ticker: str, price: float, at: float | None = None) -> None:
        """Latest price for a ticker. Moves its open P&L."""
        if price is None or price <= 0:
            return
        ticker = ticker.upper()
        at = at or time.time()
        with self._lock:
            self.marks[ticker] = (float(price), at)
            pos = self.positions.get(ticker)
            if pos:
                pos.mark, pos.marked_at = float(price), at

    # ------------------------------------------------------------------ orders
    def makeTrade(self, trade: Trade) -> Trade:
        """Fill a market order at trade.price (the current price). Returns the fill."""
        trade.ticker = trade.ticker.upper()
        trade.side = trade.side.upper()
        if trade.side not in ("BUY", "SELL"):
            raise ValueError("side must be BUY or SELL")
        if int(trade.shares) <= 0:
            raise ValueError("shares must be a whole number above 0")
        if not trade.price or trade.price <= 0:
            raise ValueError(f"no price for {trade.ticker}")
        trade.shares = int(trade.shares)
        trade.price = float(trade.price)
        with self._lock:
            self._roll_day()
            trade.id = next(self._ids)
            self._apply(trade)
            self.trades.append(trade)
            self.currentTrade = trade
            self.mark(trade.ticker, trade.price, trade.at)
            self.calculatePnL()
            return trade

    def buy(self, ticker: str, shares: int, price: float) -> Trade:
        return self.makeTrade(Trade(ticker=ticker, side="BUY", shares=shares, price=price))

    def sell(self, ticker: str, shares: int, price: float) -> Trade:
        """Sells a long, or opens / adds to a short."""
        return self.makeTrade(Trade(ticker=ticker, side="SELL", shares=shares, price=price))

    def flatten(self, ticker: str, price: float) -> Trade | None:
        """Close the whole position (ToS Flat)."""
        pos = self.positions.get(ticker.upper())
        if not pos or not pos.shares:
            return None
        side = "SELL" if pos.shares > 0 else "BUY"
        return self.makeTrade(Trade(ticker=ticker, side=side, shares=abs(pos.shares), price=price))

    def reverse(self, ticker: str, price: float) -> Trade | None:
        """Flip the position to the same size on the other side (ToS Reverse)."""
        pos = self.positions.get(ticker.upper())
        if not pos or not pos.shares:
            return None
        side = "SELL" if pos.shares > 0 else "BUY"
        return self.makeTrade(Trade(ticker=ticker, side=side, shares=2 * abs(pos.shares), price=price))

    def modifyTrade(self, trade_id: int, shares: int | None = None, price: float | None = None) -> Trade:
        """Correct a fill's shares or price, then rebuild that ticker's position from its fills."""
        with self._lock:
            trade = next((t for t in self.trades if t.id == trade_id), None)
            if trade is None:
                raise KeyError(f"no trade {trade_id}")
            if shares is not None:
                if int(shares) <= 0:
                    raise ValueError("shares must be a whole number above 0")
                trade.shares = int(shares)
            if price is not None:
                if price <= 0:
                    raise ValueError("price must be above 0")
                trade.price = float(price)
            self._rebuild(trade.ticker)
            self.calculatePnL()
            return trade

    def reset(self) -> None:
        """Start the paper account over."""
        with self._lock:
            self.__init__()

    # ------------------------------------------------------------------ P&L
    def calculatePnL(self, ticker: str | None = None) -> dict:
        """Per-ticker P&L (ticker given) or the global P&L across every ticker."""
        with self._lock:
            self._roll_day()
            positions = list(self.positions.values())
            self.tradePnL = sum(p.open_pnl for p in positions)
            self.dailyPnL = sum(p.day_pnl for p in positions)
            total = {
                "open_pnl": round(self.tradePnL, 2),
                "realized_day": round(sum(p.realized_day for p in positions), 2),
                "day_pnl": round(self.dailyPnL, 2),
                "open_positions": sum(1 for p in positions if p.shares),
            }
            if ticker is None:
                return total
            pos = self.positions.get(ticker.upper()) or Position(ticker=ticker.upper())
            if pos.mark is None and pos.ticker in self.marks:
                pos.mark = self.marks[pos.ticker][0]
            return pos.view()

    def snapshot(self, ticker: str | None = None, recent: int = 20) -> dict:
        """Everything the trade strip shows: this ticker, every position, the global total, recent fills."""
        with self._lock:
            total = self.calculatePnL()
            return {
                "day": self.day,
                "ticker": self.calculatePnL(ticker) if ticker else None,
                "positions": [p.view() for p in sorted(self.positions.values(), key=lambda p: p.ticker)],
                "total": total,
                "trades": [asdict(t) | {"amt": round(t.amt, 2)} for t in reversed(self.trades[-recent:])],
            }

    # ------------------------------------------------------------------ internals
    def _apply(self, trade: Trade) -> None:
        pos = self.positions.setdefault(trade.ticker, Position(ticker=trade.ticker))
        signed = trade.shares if trade.side == "BUY" else -trade.shares
        realized = 0.0
        if pos.shares == 0 or (pos.shares > 0) == (signed > 0):
            # opening or adding: new average price
            new = pos.shares + signed
            pos.avg_price = (pos.avg_price * abs(pos.shares) + trade.price * abs(signed)) / abs(new)
            pos.shares = new
        else:
            # closing, maybe flipping to the other side
            closing = min(abs(signed), abs(pos.shares))
            per_share = trade.price - pos.avg_price if pos.shares > 0 else pos.avg_price - trade.price
            realized = per_share * closing
            new = pos.shares + signed
            if new == 0:
                pos.avg_price = 0.0
            elif (new > 0) != (pos.shares > 0):
                pos.avg_price = trade.price  # flipped: the rest opened at this price
            pos.shares = new
        if _et_day(trade.at) == self.day:
            pos.realized_day += realized
        trade.realized = round(realized, 2)
        trade.direction = pos.direction

    def _rebuild(self, ticker: str) -> None:
        old = self.positions.pop(ticker, None)
        pos = self.positions.setdefault(ticker, Position(ticker=ticker))
        if old:
            pos.mark, pos.marked_at = old.mark, old.marked_at
        for t in self.trades:
            if t.ticker == ticker:
                self._apply(t)

    def _roll_day(self) -> None:
        """A new ET day: day P&L starts over, open positions carry, fills from before stay listed."""
        today = _et_day(time.time())
        if today != self.day:
            self.day = today
            for p in self.positions.values():
                p.realized_day = 0.0


# one paper account for the whole process
ACCOUNT = Execute()
