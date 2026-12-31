"""All configuration comes from environment variables (see .env.example).

Scripts run on the host (record_llm.py, llm_check.py) also read the repository's
.env, so the API key is set in one place. Variables already set in the
environment win. Containers get only the variables docker-compose.yml lists
for them (no env_file), so secrets meant for host scripts stay on the host.
"""
from __future__ import annotations

import os
import re
from pathlib import Path


def _load_dotenv() -> None:
    root = Path(__file__).resolve().parents[2]
    path = root / ".env"
    if not path.is_file():
        return
    for line in path.read_text().splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key, value = key.strip().removeprefix("export ").strip(), value.strip()
        if value[:1] in "\"'" and value[-1:] == value[:1] and len(value) >= 2:
            value = value[1:-1]
        elif value.startswith("#"):              # "KEY=   # comment": empty value, as in Docker Compose
            value = ""
        elif " #" in value or "\t#" in value:    # "KEY=value  # comment"
            value = re.split(r"\s#", value, maxsplit=1)[0].rstrip()
        os.environ.setdefault(key, value)


_load_dotenv()


def env(name: str, default=None, cast=str):
    value = os.environ.get(name)
    if value is None or value == "":
        return default
    if cast is bool:
        return value.strip().lower() in ("1", "true", "yes", "on")
    return cast(value)


# --- Kafka
KAFKA_BOOTSTRAP = env("KAFKA_BOOTSTRAP", "localhost:9094")
TOPIC_CHUNKS = env("TOPIC_CHUNKS", "chunks")
TOPIC_CANDIDATES = env("TOPIC_CANDIDATES", "candidate-facts")
TOPIC_FACTS = env("TOPIC_FACTS", "facts")
TOPIC_DLQ = env("TOPIC_DLQ", "dlq")
# idempotent producer (no duplicates caused by producer retries); a toggle for the Duplicates experiment
PRODUCER_IDEMPOTENCE = env("PRODUCER_IDEMPOTENCE", True, bool)
# "chunk": spread chunks of one report over partitions (more parallelism)
# "report": all chunks of a report in one partition, in order (Ordering experiment)
CHUNK_KEY_MODE = env("CHUNK_KEY_MODE", "chunk")

# --- LLM (OpenAI-compatible chat completions API: mock-llm, Ollama, or a hosted API)
LLM_BASE_URL = env("LLM_BASE_URL", "http://localhost:8000/v1")
LLM_API_KEY = env("LLM_API_KEY", "none")
LLM_MODEL = env("LLM_MODEL", "gemini-3.5-flash-lite")
LLM_TIMEOUT_S = env("LLM_TIMEOUT_S", 120.0, float)
LLM_MAX_RETRIES = env("LLM_MAX_RETRIES", 6, int)
LLM_TEMPERATURE = env("LLM_TEMPERATURE", 0.0, float)
# "json_object": send response_format={"type": "json_object"}; "none": rely on the prompt only
LLM_JSON_MODE = env("LLM_JSON_MODE", "json_object")
# client-side throttle in requests per minute and process (0 = off)
LLM_RPM = env("LLM_RPM", 0.0, float)
# optional, e.g. "low" or "none" for thinking models (Gemini maps it to its thinking budget)
LLM_REASONING_EFFORT = env("LLM_REASONING_EFFORT", "")

# The real LLM used once to record responses (make record / make llm-check).
# Kept apart from LLM_*, so the pipeline keeps using the mock unless LLM_* is changed.
REAL_LLM_PREFIX = "REAL_LLM_"

# --- Stored LLM outputs (idempotency under non-determinism)
REDIS_URL = env("REDIS_URL", "redis://localhost:6379/0")
USE_OUTPUT_STORE = env("USE_OUTPUT_STORE", True, bool)

# --- Validator
RULES_PATH = env("RULES_PATH", "config/validator-rules.yaml")
ALIAS_INDEX_PATH = env("ALIAS_INDEX_PATH", "data/aliases/alias_index.json")

# --- Neo4j
NEO4J_URI = env("NEO4J_URI", "bolt://localhost:7687")
NEO4J_USER = env("NEO4J_USER", "neo4j")
NEO4J_PASSWORD = env("NEO4J_PASSWORD", "pdi-password")
IDEMPOTENT_WRITES = env("IDEMPOTENT_WRITES", True, bool)   # MERGE vs. naive CREATE
NEO4J_CONSTRAINTS = env("NEO4J_CONSTRAINTS", True, bool)   # uniqueness constraints

# --- Chunking
CHUNK_MAX_CHARS = env("CHUNK_MAX_CHARS", 2000, int)

# --- Failure injection (see common/faults.py)
FAIL_POINT = env("FAIL_POINT", "")
FAIL_PROB = env("FAIL_PROB", 0.0, float)

LOG_LEVEL = env("LOG_LEVEL", "INFO")
