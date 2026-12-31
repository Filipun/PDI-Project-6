"""Mock LLM: replays recorded responses through an OpenAI-compatible
/v1/chat/completions endpoint, with configurable latency, rate limit, error
rate and output variation.

Recordings: RECORDINGS_DIR/<model>/*.jsonl, lines {"request_hash": ..., "content": ...}
written by scripts/record_llm.py. A request is answered from the recordings of
the model it names (LLM_MODEL of the extractor), matched by
common.prompt.request_hash; if only one model is recorded, any model name works.
A request without a recording gets HTTP 422 (MOCK_ON_MISS=error, default: the
chunk goes to the DLQ and nothing is stored) or {"facts": []} (MOCK_ON_MISS=empty).

Configuration: env vars at start (MOCK_*), changeable at runtime:
    curl -X PUT localhost:8000/config -H 'content-type: application/json' -d '{"rate_limit_rps": 5}'
    curl localhost:8000/stats

Run with a single uvicorn worker, so that the rate limit is global.
"""
from __future__ import annotations

import asyncio
import json
import os
import random
import time
from pathlib import Path
from typing import Optional

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel

from common.prompt import request_hash


class MockConfig(BaseModel):
    latency_ms: float = float(os.environ.get("MOCK_LATENCY_MS", 2000))
    latency_jitter_ms: float = float(os.environ.get("MOCK_LATENCY_JITTER_MS", 500))
    rate_limit_rps: float = float(os.environ.get("MOCK_RATE_LIMIT_RPS", 0))     # 0 = unlimited
    rate_limit_burst: int = int(os.environ.get("MOCK_RATE_LIMIT_BURST", 1))
    error_rate: float = float(os.environ.get("MOCK_ERROR_RATE", 0))             # HTTP 500/503
    variation_rate: float = float(os.environ.get("MOCK_VARIATION_RATE", 0))     # perturbed output
    on_miss: str = os.environ.get("MOCK_ON_MISS", "error")                      # error | empty
    seed: Optional[int] = None


class ConfigPatch(BaseModel):
    latency_ms: Optional[float] = None
    latency_jitter_ms: Optional[float] = None
    rate_limit_rps: Optional[float] = None
    rate_limit_burst: Optional[int] = None
    error_rate: Optional[float] = None
    variation_rate: Optional[float] = None
    on_miss: Optional[str] = None
    seed: Optional[int] = None


app = FastAPI(title="mock-llm")
cfg = MockConfig()
rng = random.Random(cfg.seed)
recordings: dict[str, dict[str, str]] = {}     # model -> request_hash -> content
stats: dict[str, int] = {}


def reset_stats() -> None:
    stats.clear()
    stats.update(requests=0, ok=0, http_429=0, http_5xx=0, hits=0, misses=0, varied=0)


class TokenBucket:
    def __init__(self):
        self.tokens = float(cfg.rate_limit_burst)
        self.last = time.monotonic()

    def take(self) -> Optional[float]:
        """None if a token was taken, else seconds until the next token."""
        now = time.monotonic()
        if cfg.rate_limit_rps <= 0:
            self.tokens, self.last = float(cfg.rate_limit_burst), now   # full bucket when the limit is enabled
            return None
        self.tokens = min(cfg.rate_limit_burst, self.tokens + (now - self.last) * cfg.rate_limit_rps)
        self.last = now
        if self.tokens >= 1:
            self.tokens -= 1
            return None
        return (1 - self.tokens) / cfg.rate_limit_rps


bucket = TokenBucket()


@app.on_event("startup")
def load_recordings() -> None:
    reset_stats()
    root = Path(os.environ.get("RECORDINGS_DIR", "/recordings"))
    for path in sorted(root.rglob("*.jsonl")):
        with path.open(encoding="utf-8") as f:
            for line in f:
                rec = json.loads(line)
                model = rec.get("model") or path.parent.name
                recordings.setdefault(model, {})[rec["request_hash"]] = rec["content"]
    summary = ", ".join(f"{m}: {len(r)}" for m, r in recordings.items()) or "none"
    print(f"mock-llm: recorded responses from {root}: {summary}", flush=True)


def recordings_for(model: Optional[str]) -> dict[str, str]:
    if model in recordings:
        return recordings[model]
    if len(recordings) == 1:
        return next(iter(recordings.values()))
    return {}


def vary(content: str) -> str:
    """Simulate LLM non-determinism: drop a fact, shuffle order, jitter confidence."""
    try:
        data = json.loads(content)
        facts = list(data["facts"])
    except (ValueError, KeyError, TypeError):
        return content
    if facts and rng.random() < 0.5:
        facts.pop(rng.randrange(len(facts)))
    rng.shuffle(facts)
    for fact in facts:
        if isinstance(fact.get("confidence"), (int, float)):
            fact["confidence"] = round(min(1.0, max(0.0, fact["confidence"] + rng.uniform(-0.1, 0.1))), 2)
    # TODO: replace a name by one of its ATT&CK aliases (tests the alias normaliser)
    return json.dumps({"facts": facts}, ensure_ascii=False)


@app.post("/v1/chat/completions")
async def chat_completions(request: Request):
    body = await request.json()
    stats["requests"] += 1

    wait = bucket.take()
    if wait is not None:
        stats["http_429"] += 1
        return JSONResponse({"error": {"message": "rate limit exceeded"}}, status_code=429,
                            headers={"Retry-After": f"{wait:.2f}"})
    if rng.random() < cfg.error_rate:
        stats["http_5xx"] += 1
        return JSONResponse({"error": {"message": "injected failure"}}, status_code=rng.choice([500, 503]))

    await asyncio.sleep(max(0.0, rng.gauss(cfg.latency_ms, cfg.latency_jitter_ms)) / 1000)

    content = recordings_for(body.get("model")).get(request_hash(body["messages"]))
    if content is None:
        stats["misses"] += 1
        if cfg.on_miss != "empty":
            return JSONResponse({"error": {"message": f"mock-llm: no recording for this request (model {body.get('model')!r})"}},
                                status_code=422)
        content = json.dumps({"facts": []})
    else:
        stats["hits"] += 1
    if rng.random() < cfg.variation_rate:
        stats["varied"] += 1
        content = vary(content)

    stats["ok"] += 1
    return {
        "id": f"mock-{stats['requests']}",
        "object": "chat.completion",
        "created": int(time.time()),
        "model": body.get("model", "mock"),
        "choices": [{"index": 0, "message": {"role": "assistant", "content": content}, "finish_reason": "stop"}],
        "usage": {"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0},
    }


@app.get("/config")
def get_config() -> MockConfig:
    return cfg


@app.put("/config")
def put_config(patch: ConfigPatch) -> MockConfig:
    global rng
    for k, v in patch.model_dump(exclude_none=True).items():
        setattr(cfg, k, v)
    if patch.seed is not None:
        rng = random.Random(patch.seed)
    return cfg


@app.get("/stats")
def get_stats() -> dict:
    return {**stats, "recordings": {m: len(r) for m, r in recordings.items()}}


@app.post("/stats/reset")
def post_reset() -> dict:
    reset_stats()
    return stats


@app.get("/health")
def health() -> dict:
    return {"ok": True}
