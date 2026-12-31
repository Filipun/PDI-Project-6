"""Persistent LLM outputs keyed by the extraction key
(report hash, chunk id, model, prompt version).

put_if_absent() uses SET NX: if two workers extract the same chunk concurrently
(e.g. after a redelivery), both end up using the output that was stored first,
so non-deterministic LLM output cannot create two different fact sets."""
from __future__ import annotations

import redis

from . import config


class OutputStore:
    PREFIX = "llm:"

    def __init__(self, url: str = None):
        self.r = redis.Redis.from_url(url or config.REDIS_URL, decode_responses=True)

    def get(self, key: str) -> str | None:
        return self.r.get(self.PREFIX + key)

    def put_if_absent(self, key: str, value: str) -> str:
        """Store value unless a value exists; return the value that is stored."""
        if self.r.set(self.PREFIX + key, value, nx=True):
            return value
        return self.r.get(self.PREFIX + key)
