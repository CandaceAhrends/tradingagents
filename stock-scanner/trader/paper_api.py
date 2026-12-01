"""
HTTP routes (paper_api.py) for the paper account (trade_execution.ACCOUNT). Mounted by ai-agents/main.py on :8002,
so there's no extra service to start. The UI server (massive-ui /api/trade) is the only caller.

    GET  /api/paper?sym=NVDA                         -> snapshot (ticker, positions, total, trades)
    POST /api/paper/marks   {"marks": {"NVDA": 181.2, ...}}
    POST /api/paper/order   {"action": "buy" | "sell" | "flatten" | "reverse", "sym", "qty", "price"}
    POST /api/paper/modify  {"id": 3, "qty": 50, "price": 180.1}
    POST /api/paper/reset
"""

from __future__ import annotations

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel

from trade_execution import ACCOUNT

router = APIRouter(prefix="/api/paper")


class Marks(BaseModel):
    marks: dict[str, float]


class Order(BaseModel):
    action: str
    sym: str
    qty: int = 0
    price: float


class Modify(BaseModel):
    id: int
    qty: int | None = None
    price: float | None = None


@router.get("")
def snapshot(sym: str | None = None):
    return ACCOUNT.snapshot(sym.upper() if sym else None)


@router.post("/marks")
def marks(body: Marks):
    for sym, price in body.marks.items():
        ACCOUNT.mark(sym, price)
    return {"ok": True}


@router.post("/order")
def order(body: Order):
    sym = body.sym.upper()
    try:
        if body.action == "buy":
            fill = ACCOUNT.buy(sym, body.qty, body.price)
        elif body.action == "sell":
            fill = ACCOUNT.sell(sym, body.qty, body.price)
        elif body.action == "flatten":
            fill = ACCOUNT.flatten(sym, body.price)
        elif body.action == "reverse":
            fill = ACCOUNT.reverse(sym, body.price)
        else:
            raise HTTPException(400, f"unknown action {body.action}")
    except ValueError as e:
        raise HTTPException(400, str(e)) from e
    return {"fill": fill and {"id": fill.id, "side": fill.side, "shares": fill.shares, "price": fill.price, "realized": fill.realized}, **ACCOUNT.snapshot(sym)}


@router.post("/modify")
def modify(body: Modify):
    try:
        t = ACCOUNT.modifyTrade(body.id, body.qty, body.price)
    except KeyError as e:
        raise HTTPException(404, str(e)) from e
    except ValueError as e:
        raise HTTPException(400, str(e)) from e
    return ACCOUNT.snapshot(t.ticker)


@router.post("/reset")
def reset():
    ACCOUNT.reset()
    return ACCOUNT.snapshot()
