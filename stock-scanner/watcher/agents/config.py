import os
from pathlib import Path

from dotenv import load_dotenv
from ollama import AsyncClient

load_dotenv()
# MASSIVE_API_KEY lives in the stock-scanner .env one level up.
load_dotenv(Path(__file__).resolve().parents[2] / ".env")

OLLAMA_HOST = os.getenv("OLLAMA_HOST", "http://localhost:11434")

# qwen3-vl:30b is the qwen3-vl-thinking build: 262144 context,
# embedding length 2048, Q4_K_M quantization.
PARSER_MODEL = os.getenv("PARSER_MODEL", os.getenv("AGENT_MODEL", "qwen3-vl:30b"))
ANALYST_MODEL = os.getenv("ANALYST_MODEL", PARSER_MODEL)
NEWS_MODEL = os.getenv("NEWS_MODEL", ANALYST_MODEL)
NEWS_THINK = os.getenv("NEWS_THINK", "false").lower() == "true"

NUM_CTX = int(os.getenv("NUM_CTX", "32768"))
REPLY_RESERVE = int(os.getenv("REPLY_RESERVE", "8192"))

PARSER_THINK = os.getenv("PARSER_THINK", "false").lower() == "true"
ANALYST_THINK = os.getenv("ANALYST_THINK", "true").lower() == "true"
SHOW_THINKING = os.getenv("SHOW_THINKING", "false").lower() == "true"

EXPECTED_MODEL = {
    "context length": NUM_CTX,
    "embedding length": 2048,
    "quantization": "Q4_K_M",
    "renderer": "qwen3-vl-thinking",
}

EMA_LEGEND = (
    "Chart legend (dark background, green/red candles, light-blue volume "
    "bars at the bottom; the tall dark-grey bars behind the blue volume bars "
    "are VWAP, not volume and not candles): the thick light-grey line is the 5 EMA; the thick "
    "bright blue/cyan line is the 9 EMA; the thick brown/orange line drawn "
    "with large dots is the 55 EMA; the two pink lines are the 21 and 200 "
    "EMAs (the dashed pink line, closer to price, is usually the 21; the "
    "thin solid pink line, flattest and farthest from price, is usually the "
    "200). A thin grey line with black dots joins the candle closes and is "
    "not an EMA. Judge 'above' or 'below' by vertical position: higher on the "
    "screen means a higher price."
)

client = AsyncClient(host=OLLAMA_HOST)

# The Chart Analyst only reads text, so it can run on another Mac's Ollama
# (e.g. ANALYST_HOST=http://other-mac.local:11434). Defaults to OLLAMA_HOST.
ANALYST_HOST = os.getenv("ANALYST_HOST", OLLAMA_HOST)
analyst_client = (
    client if ANALYST_HOST == OLLAMA_HOST else AsyncClient(host=ANALYST_HOST)
)
# The News Analyst is text-only too; it runs next to the Chart Analyst
# unless NEWS_HOST says otherwise.
NEWS_HOST = os.getenv("NEWS_HOST", ANALYST_HOST)
news_client = analyst_client if NEWS_HOST == ANALYST_HOST else AsyncClient(host=NEWS_HOST)


async def check_model(model: str, ollama: AsyncClient = client) -> list[str]:
    """Return warnings if the model differs from the expected spec."""
    info = await ollama.show(model)
    mi = info.modelinfo or {}
    arch = mi.get("general.architecture", "")
    found = {
        "context length": mi.get(f"{arch}.context_length"),
        "embedding length": mi.get(f"{arch}.embedding_length"),
        "quantization": (info.details.quantization_level if info.details else None),
    }
    warnings = []
    for key, value in found.items():
        want = EXPECTED_MODEL[key]
        if key == "context length":
            if value is not None and value < want:
                warnings.append(f"{model}: context length {value} < requested {want}")
        elif value is not None and value != want:
            warnings.append(f"{model}: {key} is {value}, expected {want}")
    return warnings
