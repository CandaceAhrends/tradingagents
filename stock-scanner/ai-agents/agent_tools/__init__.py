# agent_tools/__init__.py

from .news import get_stock_news
from .trading import execute_simulated_trade
from .technicals import fetch_technical_data


# 1. List for Ollama's `tools` parameter
AVAILABLE_TOOLS = [
    execute_simulated_trade,
    get_stock_news,
    fetch_technical_data

]

# 2. Router for dynamic execution in main.py
TOOL_ROUTER = {
    "execute_simulated_trade": execute_simulated_trade,
    "get_stock_news": get_stock_news,
    "fetch_technical_data": fetch_technical_data
}
