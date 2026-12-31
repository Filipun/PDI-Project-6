"""Extractor failure handling, with the LLM simulated by httpx.MockTransport."""
import json

import httpx
import pytest

from common import config, llm_client
from common.llm_client import LLMClient, LLMConfigError
from common.messages import CandidateMsg, ChunkMsg, RejectedMsg
from extractor.main import extract

OK = {"choices": [{"message": {"role": "assistant", "content": '{"facts": []}'}}]}
CHUNK = ChunkMsg(report_id="aa23-025a", report_hash="h", chunk_id=3, n_chunks=10, text="text")


class FakeStore:
    def __init__(self):
        self.data = {}

    def get(self, key):
        return self.data.get(key)

    def put_if_absent(self, key, value):
        return self.data.setdefault(key, value)


@pytest.fixture(autouse=True)
def fast_retries(monkeypatch):
    monkeypatch.setattr(config, "LLM_MAX_RETRIES", 2)
    monkeypatch.setattr(llm_client.time, "sleep", lambda s: None)


def client(*responses) -> LLMClient:
    """LLM that answers with the given (status, body) pairs in turn, repeating the last one."""
    calls = []

    def handler(request):
        status, body = responses[min(len(calls), len(responses) - 1)]
        calls.append(request)
        return httpx.Response(status, json=body) if not isinstance(body, str) else httpx.Response(status, text=body)

    llm = LLMClient(base_url="http://llm/v1", model="m", rpm=0)
    llm.http = httpx.Client(base_url="http://llm/v1", transport=httpx.MockTransport(handler))
    llm.calls = calls
    return llm


def test_success_is_stored_and_reused():
    store, llm = FakeStore(), client((200, OK))
    first = extract(CHUNK, llm, store)
    second = extract(CHUNK, llm, store)
    assert isinstance(first, CandidateMsg) and not first.from_store
    assert isinstance(second, CandidateMsg) and second.from_store
    assert len(llm.calls) == 1


def test_transient_errors_are_retried():
    llm = client((429, {}), (503, {}), (200, OK))
    assert isinstance(extract(CHUNK, llm, None), CandidateMsg)
    assert llm.stats["retries"] == 2


def test_exhausted_retries_go_to_dlq_and_store_nothing():
    store, llm = FakeStore(), client((503, {}))
    res = extract(CHUNK, llm, store)
    assert isinstance(res, RejectedMsg)
    assert (res.stage, res.reason) == ("extractor", "llm_retries_exhausted")
    assert len(llm.calls) == config.LLM_MAX_RETRIES + 1
    assert ChunkMsg.model_validate_json(res.payload) == CHUNK     # can be re-driven
    assert not store.data


@pytest.mark.parametrize("status, body, reason", [
    (400, {"error": "context length exceeded"}, "llm_rejected_request"),
    (200, "not json", "llm_bad_response"),
    (200, {"choices": []}, "llm_bad_response"),
])
def test_permanent_errors_go_to_dlq_without_retry(status, body, reason):
    llm = client((status, body))
    res = extract(CHUNK, llm, None)
    assert isinstance(res, RejectedMsg) and res.reason == reason
    assert len(llm.calls) == 1


def test_configuration_errors_crash_instead_of_dead_lettering():
    with pytest.raises(LLMConfigError):
        extract(CHUNK, client((401, {"error": "bad key"})), None)


def test_dlq_record_is_json_serialisable():
    res = extract(CHUNK, client((503, {})), None)
    json.loads(res.model_dump_json())


def test_gemini_invalid_key_is_a_configuration_error():
    body = {"error": {"code": 400, "message": "API key not valid. Please pass a valid API key.",
                      "status": "INVALID_ARGUMENT", "details": [{"reason": "API_KEY_INVALID"}]}}
    with pytest.raises(LLMConfigError):
        extract(CHUNK, client((400, body)), None)


@pytest.mark.parametrize("mode, expected", [("json_object", {"type": "json_object"}), ("none", None)])
def test_json_mode(mode, expected):
    llm = client((200, OK))
    llm.json_mode = mode
    extract(CHUNK, llm, None)
    assert json.loads(llm.calls[0].content).get("response_format") == expected


def test_from_env(monkeypatch):
    for k, v in {"X_BASE_URL": "https://example/v1/", "X_MODEL": "gem", "X_API_KEY": "k",
                 "X_JSON_MODE": "none", "X_RPM": "6", "X_REASONING_EFFORT": "low"}.items():
        monkeypatch.setenv(k, v)
    llm = LLMClient.from_env("X_")
    assert (llm.base_url, llm.model, llm.json_mode, llm.min_interval, llm.reasoning_effort) == \
        ("https://example/v1", "gem", "none", 10.0, "low")
    monkeypatch.delenv("X_MODEL")
    with pytest.raises(LLMConfigError):
        LLMClient.from_env("X_")


def test_throttle_spaces_requests(monkeypatch):
    clock = {"t": 100.0}
    sleeps = []
    monkeypatch.setattr(llm_client.time, "monotonic", lambda: clock["t"])
    monkeypatch.setattr(llm_client.time, "sleep", lambda s: (sleeps.append(s), clock.__setitem__("t", clock["t"] + s)))
    llm = client((200, OK))
    llm.min_interval = 12.0                      # 5 requests per minute
    extract(CHUNK, llm, None)
    extract(CHUNK, llm, None)
    assert sleeps == [12.0]
