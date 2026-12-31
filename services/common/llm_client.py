"""Client for an OpenAI-compatible /chat/completions endpoint: mock-llm,
Ollama's /v1 API, or a hosted API such as Gemini
(https://generativelanguage.googleapis.com/v1beta/openai) or OpenAI.
Retries 429 / 5xx / timeouts; optional client-side throttle (requests per minute)."""
from __future__ import annotations

import logging
import random
import time

import httpx

from . import config

log = logging.getLogger(__name__)


class LLMRetryable(Exception):
    def __init__(self, msg: str, retry_after: float | None = None):
        super().__init__(msg)
        self.retry_after = retry_after


class LLMFailed(Exception):
    """The LLM call failed for good: retries exhausted, or a permanent error
    (4xx other than 429, malformed response). Retrying the message would fail
    again, so the caller should dead-letter it instead of crashing."""

    def __init__(self, reason: str, detail: str, attempts: int):
        super().__init__(f"{reason}: {detail}")
        self.reason, self.detail, self.attempts = reason, detail, attempts


class LLMConfigError(RuntimeError):
    """Not the message's fault (bad API key, URL, model name): not dead-lettered."""


# Some providers report a bad key as 400 instead of 401/403 (Gemini: API_KEY_INVALID)
_CONFIG_ERROR_MARKERS = ("API_KEY_INVALID", "API key not valid", "PERMISSION_DENIED")


class LLMClient:
    def __init__(self, base_url: str = None, model: str = None, api_key: str = None,
                 json_mode: str = None, rpm: float = None, reasoning_effort: str = None):
        self.base_url = (base_url or config.LLM_BASE_URL).rstrip("/")
        self.model = model or config.LLM_MODEL
        self.json_mode = json_mode if json_mode is not None else config.LLM_JSON_MODE
        self.reasoning_effort = reasoning_effort if reasoning_effort is not None else config.LLM_REASONING_EFFORT
        rpm = config.LLM_RPM if rpm is None else rpm
        self.min_interval = 60.0 / rpm if rpm and rpm > 0 else 0.0
        self._last_request = 0.0
        self.http = httpx.Client(
            base_url=self.base_url,
            headers={"Authorization": f"Bearer {api_key or config.LLM_API_KEY}"},
            timeout=config.LLM_TIMEOUT_S,
        )
        self.stats = {"calls": 0, "retries": 0, "http_429": 0, "http_5xx": 0, "timeouts": 0, "failed": 0}

    @classmethod
    def from_env(cls, prefix: str = "LLM_") -> "LLMClient":
        """Client configured by <prefix>BASE_URL, MODEL, API_KEY, JSON_MODE, RPM, REASONING_EFFORT."""
        get = lambda name, cast=str: config.env(prefix + name, None, cast)  # noqa: E731
        base_url, model = get("BASE_URL"), get("MODEL")
        if not base_url or not model:
            raise LLMConfigError(f"set {prefix}BASE_URL and {prefix}MODEL (in .env, see .env.example)")
        return cls(base_url=base_url, model=model, api_key=get("API_KEY") or "none",
                   json_mode=get("JSON_MODE") or "json_object", rpm=get("RPM", float) or 0.0,
                   reasoning_effort=get("REASONING_EFFORT") or "")

    def _throttle(self) -> None:
        if self.min_interval:
            wait = self._last_request + self.min_interval - time.monotonic()
            if wait > 0:
                time.sleep(wait)
            self._last_request = time.monotonic()

    def list_models(self) -> list[str]:
        r = self.http.get("/models")
        if r.status_code >= 400:
            raise LLMConfigError(f"HTTP {r.status_code} from {r.request.url}: {r.text[:300]}")
        return sorted(m["id"].removeprefix("models/") for m in r.json().get("data", []))

    def _once(self, messages: list[dict]) -> str:
        self.stats["calls"] += 1
        body = {"model": self.model, "messages": messages, "temperature": config.LLM_TEMPERATURE}
        if self.json_mode == "json_object":
            body["response_format"] = {"type": "json_object"}
        if self.reasoning_effort:
            body["reasoning_effort"] = self.reasoning_effort
        try:
            r = self.http.post("/chat/completions", json=body)
        except httpx.TimeoutException as e:
            self.stats["timeouts"] += 1
            raise LLMRetryable(f"timeout: {e}") from e
        except httpx.TransportError as e:
            raise LLMRetryable(f"transport: {e}") from e
        if r.status_code == 429:
            self.stats["http_429"] += 1
            ra = r.headers.get("retry-after")
            raise LLMRetryable("HTTP 429", float(ra) if ra else None)
        if r.status_code >= 500:
            self.stats["http_5xx"] += 1
            raise LLMRetryable(f"HTTP {r.status_code}")
        if r.status_code == 400 and any(m in r.text for m in _CONFIG_ERROR_MARKERS):
            raise LLMConfigError(f"invalid API key or permission for {r.request.url}: {r.text[:300]}")
        if r.status_code in (400, 413, 422):
            # this request is wrong (e.g. chunk too long for the context): dead-letter the message
            raise LLMFailed("llm_rejected_request", f"HTTP {r.status_code}: {r.text[:300]}", self.stats["calls"])
        if r.status_code >= 400:
            # 401/403/404...: wrong key, URL or model; every message would fail the same way,
            # so do not dead-letter the corpus: crash and let the operator fix the configuration
            raise LLMConfigError(f"HTTP {r.status_code} from {r.request.url}: {r.text[:300]}")
        try:
            content = r.json()["choices"][0]["message"]["content"]
        except (ValueError, LookupError, TypeError) as e:
            raise LLMFailed("llm_bad_response", f"{type(e).__name__}: {r.text[:300]}", self.stats["calls"]) from e
        if not isinstance(content, str):
            raise LLMFailed("llm_bad_response", f"content is {type(content).__name__}", self.stats["calls"])
        return content

    def complete(self, messages: list[dict]) -> tuple[str, float]:
        """Return (content, latency_ms); exponential backoff with jitter.

        Raises LLMFailed when retries are exhausted or the error is permanent."""
        for attempt in range(config.LLM_MAX_RETRIES + 1):
            self._throttle()                 # waiting for the throttle is not LLM latency
            t0 = time.monotonic()
            try:
                return self._once(messages), (time.monotonic() - t0) * 1000
            except LLMFailed as e:
                self.stats["failed"] += 1
                e.attempts = attempt + 1
                raise
            except LLMRetryable as e:
                if attempt == config.LLM_MAX_RETRIES:
                    self.stats["failed"] += 1
                    raise LLMFailed("llm_retries_exhausted", str(e), attempt + 1) from e
                self.stats["retries"] += 1
                delay = e.retry_after or min(30.0, 0.5 * 2 ** attempt) * (0.5 + random.random())
                log.info("LLM %s, retry %d in %.1fs", e, attempt + 1, delay)
                time.sleep(delay)
        raise AssertionError("unreachable")
