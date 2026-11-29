import os
from dotenv import load_dotenv
from ollama import AsyncClient

load_dotenv()

VISION_MODEL = os.getenv("VISION_MODEL", "qwen3-vl:30b")
TEXT_MODEL = os.getenv("AGENT_MODEL", "qwen3.8:27b")

ollama_client = AsyncClient(host="http://localhost:11434")


async def describe_frames(frames: list[str]) -> str:
    """Stage 1: Vision model converts raw chart frames into structured text."""
    resp = await ollama_client.chat(
        model=VISION_MODEL,
        messages=[
            {
                "role": "user",
                "content": (
                    "You are an objective visual chart transcriber. Describe these "
                    "chronological frames factually: list visible price levels, "
                    "candle colors and direction, moving average positions, and "
                    "volume bar changes. Do not give trading advice."
                ),
                "images": frames,
            }
        ],
        keep_alive="30m",
    )
    return resp["message"]["content"]


async def analyze_description(visual_summary: str, market_context: str = "") -> str:
    """Stage 2: Text model analyzes the description and decides next actions."""
    prompt = f"Chart visual observation:\n{visual_summary}\n"
    if market_context:
        prompt += f"\nAdditional ticker context:\n{market_context}\n"
    prompt += "\nAnalyze this setup and summarize key momentum or support/resistance signals."

    resp = await ollama_client.chat(
        model=TEXT_MODEL,
        messages=[{"role": "user", "content": prompt}],
        keep_alive="30m",
    )
    return resp["message"]["content"]


async def run_pipeline(frames: list[str]) -> str:
    visual_text = await describe_frames(frames)
    print("--- Stage 1 (Vision Description) ---")
    print(visual_text)

    analysis = await analyze_description(visual_text)
    print("\n--- Stage 2 (Text Analysis) ---")
    print(analysis)
    return analysis
