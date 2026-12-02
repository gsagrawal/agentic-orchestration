"""Counting tokens, behind an interface: every provider counts differently, and the executor serves several models.

The default is an estimate that needs no tokenizer. A counter for one provider (its own tokenizer, or its token-counting call)
can be put in `counter_for` later without touching anything that uses the count. The estimate is rough, which is what the
safety margin in the budget is for."""
import json
from typing import Protocol

CHARS_PER_TOKEN = 4  # a common rule of thumb for English text and JSON; code and other languages can be worse
PER_MESSAGE_TOKENS = 4  # the framing every message costs


class TokenCounter(Protocol):
    def count(self, message: dict) -> int: ...


class ApproxTokenCounter:
    def count(self, message: dict) -> int:
        return len(json.dumps(message, ensure_ascii=False, default=str)) // CHARS_PER_TOKEN + PER_MESSAGE_TOKENS


def counter_for(model: str) -> TokenCounter:
    return ApproxTokenCounter()
