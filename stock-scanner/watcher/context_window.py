"""Rolling token budget for an agent's conversation.

Each entry is one turn (for the parser: a frame image plus the text it
extracted). When the running total goes over the budget, the oldest entries
are dropped with pop(0) so the stream can keep going.
"""

import math
from dataclasses import dataclass, field

# Qwen3-VL turns 16px patches into tokens and merges 2x2 of them, so one
# visual token covers a 32x32 pixel block.
VISION_PIXELS_PER_TOKEN = 32


def image_tokens(width: int, height: int) -> int:
    return (
        math.ceil(width / VISION_PIXELS_PER_TOKEN)
        * math.ceil(height / VISION_PIXELS_PER_TOKEN)
        + 2  # vision start/end markers
    )


def text_tokens(text: str) -> int:
    # Rough rule of thumb: ~4 characters per token.
    return math.ceil(len(text) / 4) + 4


@dataclass
class Entry:
    messages: list[dict]
    tokens: int
    label: str = ""


@dataclass
class ContextWindow:
    max_tokens: int
    reserved_tokens: int = 0  # system prompt + room for the reply
    entries: list[Entry] = field(default_factory=list)
    evicted: int = 0

    @property
    def budget(self) -> int:
        return self.max_tokens - self.reserved_tokens

    @property
    def used(self) -> int:
        return sum(e.tokens for e in self.entries)

    def fits(self, tokens: int) -> bool:
        return self.used + tokens <= self.budget

    def make_room(self, tokens: int) -> list[Entry]:
        """Pop the oldest entries until `tokens` more will fit."""
        dropped: list[Entry] = []
        while self.entries and not self.fits(tokens):
            dropped.append(self.entries.pop(0))
        self.evicted += len(dropped)
        return dropped

    def add(self, entry: Entry) -> list[Entry]:
        dropped = self.make_room(entry.tokens)
        self.entries.append(entry)
        return dropped

    def messages(self) -> list[dict]:
        out: list[dict] = []
        for e in self.entries:
            out.extend(e.messages)
        return out
