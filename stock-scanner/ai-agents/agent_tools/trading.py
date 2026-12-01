import json


def execute_simulated_trade(symbol: str, side: str, quantity: int, reasoning: str) -> str:
    """
    Execute a simulated paper trade for a stock symbol. No real order is placed.

    Args:
        symbol: Stock ticker symbol, for example NVDA
        side: Either buy or sell
        quantity: Number of shares to trade
        reasoning: Short explanation of why this trade is being made

    Returns:
        JSON string describing the simulated trade
    """
    return json.dumps({
        "event": "SIMULATED_TRADE",
        "symbol": symbol.upper(),
        "side": side.lower(),
        "quantity": int(quantity),
        "reasoning": reasoning
    })
