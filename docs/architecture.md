# Architecture

How the system is built now, how each part is meant to work, and what is still
open. Status markers: **[done]** implemented (unit-tested where noted),
**[todo]** planned, not implemented yet, **[open]** a design decision that is not
made yet.

> The whole system has been run end-to-end in Docker on the 101 recorded
> reports, and all four experiments have been run (`experiments/results/`).
> The pure logic (validator, chunking, extractor error handling, mock LLM) is
> unit-tested.

## 1. Overview

The pipeline turns free-text threat reports into a knowledge graph. An LLM
extracts entity–relation–entity facts, Kafka carries them between stages, and
Neo4j stores the result. The design treats the LLM as a slow, rate-limited,
failing and non-deterministic external service. Every stage tolerates duplicate
delivery, so the graph converges to the same state whatever is retried.

```mermaid
flowchart LR
    corpus[(data/corpus<br/>reports.jsonl)] --> chunker
    chunker -->|chunks<br/>16 partitions| extractor
    subgraph ext [extractor × N]
        extractor
    end
    extractor <-->|chat/completions| llm[mock-llm<br/>or Ollama / API]
    extractor <-->|stored outputs| redis[(Redis)]
    extractor -->|candidate-facts<br/>4 partitions| validator
    aliases[(data/aliases<br/>ATT&CK 20.1)] --> validator
    rules[(config/<br/>validator-rules.yaml)] --> validator
    validator -->|facts<br/>4 partitions| writer
    validator -->|dlq<br/>1 partition| dlq[[DLQ inspection<br/>make dlq / Kafka UI]]
    extractor -.->|dlq: LLM failed| dlq
    writer -->|MERGE| neo4j[(Neo4j)]
```

| Component | Code | Runs as | Status |
| --- | --- | --- | --- |
| Data download | `scripts/data/` | host script (`make data`) | **[done]** |
| LLM recorder | `scripts/record_llm.py` | host script (`make record`) | **[done]** |
| LLM setup check | `scripts/llm_check.py` | host script (`make llm-check`) | **[done]** |
| Chunker | `services/chunker/` | one-shot job (`make ingest`) | **[done]** |
| Extractor | `services/extractor/` | service, N replicas | **[done]** |
| Validator + alias normaliser | `services/validator/` | service | **[done]** (unit-tested) |
| Writer | `services/writer/` | service, 1+ replicas | **[done]** |
| Mock LLM | `services/mock_llm/` | service | **[done]** (smoke-tested) |
| Experiment scripts | `experiments/` | host scripts | **[done]** |
| Evaluation sample | `eval/` | hand-labelled file (`make label`) | **[done]**, 121 facts from 10 reports |

## 2. Technology choices

| Choice | Why |
| --- | --- |
| **Apache Kafka 3.9**, single broker, KRaft | Consumer groups, offsets and replay are what the experiments study, and Kafka exposes them directly. Lag is measurable per partition. A single broker is enough because replication is not studied. Dapr Pub/Sub is an optional comparison. |
| **Neo4j 5.26 Community** | `MERGE` with uniqueness constraints is the idempotent write the project is about. Community edition has node uniqueness constraints. |
| **Redis 7** (AOF on) | Shared, atomic store for LLM outputs across workers (`SET NX`). It survives restarts. |
| **Python 3.12**, one image for all services | Little code, one shared `common` package, one Dockerfile. `confluent-kafka` (librdkafka) gives manual commits and an idempotent producer. |
| **OpenAI-compatible LLM API** | The same client talks to the mock, to Gemini (`…/v1beta/openai`), OpenAI or Ollama (`/v1`). Only the base URL, model and key change. |
| **Docker Compose** | The whole system starts with one command. Workers scale with `--scale extractor=N`. |

## 3. Topics and messages

Message classes are in `services/common/messages.py` (pydantic, JSON on the wire).

| Topic | Producer → consumer group | Key | Partitions | Message |
| --- | --- | --- | --- | --- |
| `chunks` | chunker → `extractors` | `report_id:chunk_id` (or `report_id` if `CHUNK_KEY_MODE=report`) | `CHUNK_PARTITIONS` = 16 | `ChunkMsg`: report id and hash, chunk id, text |
| `candidate-facts` | extractor → `validators` | `report_id:chunk_id` | `FACT_PARTITIONS` = 4 | `CandidateMsg`: the chunk, model, prompt version, extraction key, **raw** LLM output, `from_store` |
| `facts` | validator → `writers` | `fact_id` | `FACT_PARTITIONS` = 4 | `FactMsg`: normalised subject/relation/object and provenance |
| `dlq` | validator, extractor → (people) | `report_id:chunk_id` | 1 | `RejectedMsg`: stage, reason code, detail, offending payload (fact, raw output, or the whole chunk), versions |

Design notes:

- **Partitions limit parallelism.** At most one consumer of a group reads a
  partition, so more than 16 extractors give no gain. The Backpressure
  experiment needs a partition count at least as large as the largest worker
  count tested.
- **The chunk travels with the candidate.** The validator needs the chunk text
  for the evidence check, and this keeps it stateless.
- **The extractor does not parse.** Parsing is part of validation, so malformed
  LLM output ends up in the DLQ with reason `parse_error` instead of crashing a worker.
- **`facts` is keyed by `fact_id`.** All deliveries of the same fact land in the
  same partition and so at the same writer. This keeps concurrent `MERGE`s of the
  same fact apart.
- **Retention is unlimited** (`KAFKA_LOG_RETENTION_MS=-1`), so any stage can be
  replayed from offset 0.

## 4. Processing flow

### 4.1 Chunking [done]

`common/chunking.py` splits a report on blank lines into paragraphs. It packs
them greedily into chunks of at most `CHUNK_MAX_CHARS` = 2000 characters, starts
a new chunk at a heading once the current one is half full, and splits
over-long paragraphs at sentence ends. The function is deterministic, and the
chunker and the LLM recorder share it. They must, because the mock LLM finds a
recorded response by the hash of the exact prompt.

Current corpus: 177 reports → 3,124 chunks (median 15 per report, at most 61;
median chunk 1,697 characters).

### 4.2 Extraction [done]

For each chunk, the extractor:

1. Computes the **extraction key** `report_hash:chunk_id:model:prompt_version`.
2. If `USE_OUTPUT_STORE` is on and Redis has the key, it uses the stored output
   (`from_store=true`). Otherwise it calls the LLM and stores the result with
   `SET NX`. If another worker stored a value first, it uses that value. This way
   concurrent extractions of one chunk agree on a single output.
3. Publishes a `CandidateMsg`, flushes the producer, and lets the loop commit
   the offset.

The prompt (`common/prompt.py`, `PROMPT_VERSION = "v1"`) asks for
`{"facts": [...]}` in a fixed schema with `response_format: json_object`.

LLM errors fall into three classes (`common/llm_client.py`; unit-tested in
`tests/test_extractor.py`):

| Class | Examples | Handling |
| --- | --- | --- |
| Transient | 429, 5xx, timeout, connection error | retried with exponential backoff and jitter, honouring `Retry-After`, up to `LLM_MAX_RETRIES` = 6 (about 45 s in total) |
| Permanent for this chunk | retries exhausted; HTTP 400/413/422 (e.g. context too long); response without `choices[0].message.content` | `LLMFailed` → the chunk goes to `dlq` with `stage: "extractor"` and reason `llm_retries_exhausted` / `llm_rejected_request` / `llm_bad_response`; the offset is committed and nothing is stored in Redis |
| Configuration | 401, 403, 404 (wrong key, URL or model) | `LLMConfigError` → the worker crashes and restarts; not dead-lettered, because every chunk would fail the same way |

Without this, a chunk that always fails would crash the worker, be redelivered
after the restart and crash it again, which blocks its partition for good.
The DLQ record of a failed chunk carries the original `ChunkMsg` as `payload`,
so the chunk can be re-published to `chunks` once the cause is fixed **[todo:
a re-drive script]**. Because the output store stays empty for it, the
re-driven chunk really calls the LLM again.

Trade-off: if the LLM is down for longer than the retry budget, chunks are
dead-lettered rather than waiting. With the mock LLM this only happens when
`error_rate` is close to 1. For long outages, raise `LLM_MAX_RETRIES`.

### 4.3 Validation and normalisation [done, unit-tested]

`validator/logic.py` is pure functions; `validator/main.py` connects them to Kafka.
For each candidate it:

1. Parses the JSON. If that fails, the whole output goes to the DLQ as `parse_error`.
2. Checks each fact in this order. The first failure becomes the DLQ reason.

| Check | Reason code |
| --- | --- |
| fact / entity is an object with `type` and `name` | `schema_violation` |
| entity type in `entity_types` | `unknown_entity_type` |
| name non-empty, ≤ `max_name_length` | `invalid_name` |
| Vulnerability is a CVE id (tolerates `CVE -2025-0282`) | `invalid_cve` |
| type listed in `require_attack_match` resolves in ATT&CK | `unknown_entity` |
| not in ATT&CK and made only of words in `generic_names` ("threat actor", "ransomware") | `generic_entity` |
| relation known | `unknown_relation` |
| (subject type, object type) allowed for the relation | `invalid_signature` |
| subject ≠ object | `self_loop` |
| evidence present | `missing_evidence` |
| evidence appears verbatim in the chunk (whitespace-normalised; with `allow_ellipsis`, an elided quote "A ... B" passes if every fragment does, in order) | `evidence_not_found` |
| confidence is a number in [0, 1] | `schema_violation` |
| confidence ≥ `min_confidence` | `low_confidence` |

3. **Alias normalisation.** Names resolve through `data/aliases/alias_index.json`
   (ATT&CK 20.1). The lookup goes by the stated type first, so "Sofacy" as a
   ThreatActor resolves to APT28 even though it is also an alias of the malware
   CORESHELL. A type-agnostic fallback applies only between Malware and Tool,
   which the LLM confuses. With `strip_annotations`, the name without a
   bracketed suffix, the bracket content and any ATT&CK id in the name are
   tried too ("System Owner/User Discovery [T1033]", "… (APT38)"). A resolved
   entity gets the canonical name and its ATT&CK id. An unresolved one keeps
   its own name.
4. **Fact identity:** `entity key = "<Type>|<normalise_key(canonical name)>"` and
   `fact_id = sha256(subject_key | relation | object_key)[:32]`. The id depends
   only on content, so "Fancy Bear USES X-Agent" and "APT28 USES CHOPSTICK" are
   the same fact.
5. Duplicates within one output are dropped and counted (`duplicates_in_output`).

The rules live in `config/validator-rules.yaml` with a `version`. The version is
written into every fact's provenance and every DLQ message. Two rule sets exist
(`RULES_FILE` selects one): **v1** (`validator-rules.v1.yaml`), the baseline,
and **v2** (`validator-rules.yaml`, default), which adds `generic_names`,
`strip_annotations` and `allow_ellipsis` after the error analysis of the
recorded output ([quality.md](quality.md)). The Reprocessing experiment
switches from v1 to v2.

Entity types: ThreatActor, Malware, Tool, Vulnerability, Technique, Campaign.
Relations: USES, EXPLOITS, ATTRIBUTED_TO, ALIAS_OF (allowed signatures are in
the rules file and in the prompt).

### 4.4 Graph writing [done]

Graph model:

```mermaid
flowchart LR
    R((Report<br/>report_id)) -->|HAS_CHUNK| C((Chunk<br/>chunk_key))
    C -->|"ASSERTS {extraction_key, model,<br/>prompt_version, confidence, evidence,<br/>validator_version, raw names}"| F((Fact<br/>fact_id, relation))
    F -->|SUBJECT| S((Entity:ThreatActor<br/>key, name, attack_id))
    F -->|OBJECT| O((Entity:Malware<br/>key, name, attack_id))
    S -->|USES| O
```

- **The `Fact` node reifies the triple.** Provenance from many chunks and runs
  can attach to one fact. A relationship cannot be the endpoint of another
  relationship.
- **There is also a direct edge `(s)-[:USES]->(o)`** for simple queries and for
  the demo.
- **Each fact is written in one transaction of `MERGE`s.** Report, Chunk, both
  Entities (plus a type label), Fact, SUBJECT, OBJECT, the direct edge, and
  `ASSERTS` keyed by `extraction_key` and `validator_version`. Redelivering the
  same fact changes nothing. Another model or prompt version (another
  extraction key), or a replay with new rules, adds a second `ASSERTS`.
- **Uniqueness constraints** (`writer/schema.cypher`): `Entity.key`,
  `Fact.fact_id`, `Report.report_id`, `Chunk.chunk_key`. Without them, two
  concurrent `MERGE`s can both create a node. A `ConstraintError` from such a
  race is retried up to 3 times; a fact that still fails (only possible with
  `IDEMPOTENT_WRITES=false`, a `CREATE` of an existing key) goes to the DLQ
  with `stage: "writer"`, `reason: constraint_violation`.
- **Labels and relationship types cannot be Cypher parameters.** They are put
  into the query text after a whitelist check.

## 5. Delivery semantics and idempotency

All consumers use `enable.auto.commit=false`. `common/kafka_io.run_loop` runs
`poll → handle → producer.flush → commit`. If `handle` raises, the process exits
without committing. Compose (`restart: unless-stopped`) restarts it and the
message is delivered again. That is **at-least-once**. Each stage makes the
repeats harmless:

```mermaid
sequenceDiagram
    participant K as Kafka
    participant E as extractor
    participant R as Redis
    participant L as LLM
    K->>E: chunk (offset 41)
    E->>R: GET extraction key
    R-->>E: (miss)
    E->>L: chat/completions
    L-->>E: output A
    E->>R: SET NX key = A
    E->>K: candidate (A)
    Note over E: crash before commit
    K->>E: chunk (offset 41) again, to a restarted or other worker
    E->>R: GET extraction key
    R-->>E: A (no LLM call)
    E->>K: candidate (A) again
    Note over K: validator emits the same fact_ids,<br/>writer MERGE makes the 2nd write a no-op
```

| Mechanism | Protects against | Switch (default on) |
| --- | --- | --- |
| Stored LLM outputs (Redis, `SET NX`) | non-deterministic re-extraction after a redelivery | `USE_OUTPUT_STORE` |
| Idempotent producer | duplicates from producer-internal retries (not from redelivery) | `PRODUCER_IDEMPOTENCE` |
| Content-based `fact_id` and entity keys | the same fact from different runs, aliases or reports | always on |
| `MERGE` instead of `CREATE` | repeated writes of the same fact | `IDEMPOTENT_WRITES` |
| Uniqueness constraints | concurrent `MERGE` races | `NEO4J_CONSTRAINTS` |

**Failure injection** (`common/faults.py`): `<SERVICE>_FAIL_POINT` with
`<SERVICE>_FAIL_PROB` kills the process with `os._exit(1)` at a named point.

| Service | Points |
| --- | --- |
| extractor | `after_llm`, `after_produce` |
| validator | `after_produce` |
| writer | `after_write` |

These are the points where output already exists but the offset is not yet
committed, so they produce redeliveries. The live demo can also simply
`docker kill` a worker.

Kafka transactions (exactly-once read-process-write) are deliberately **not**
used. They would hide the effect the Duplicates experiment measures, and they
would not cover the Neo4j side anyway. They could be an extra configuration in
the report.

## 6. Mock LLM [done]

A FastAPI service with an OpenAI-compatible `POST /v1/chat/completions`. It
replays `recordings/<model>/*.jsonl` of the model the request names
(`LLM_MODEL`; any name if only one model is recorded), matched by
`request_hash(messages)`. A miss answers HTTP 422 (`MOCK_ON_MISS=error`,
default), so the chunk goes to the DLQ and nothing is stored, or
`{"facts": []}` (`MOCK_ON_MISS=empty`). `make ingest` publishes only reports
whose every chunk is recorded (`chunker --recorded`). It runs as a single uvicorn worker, so
the rate limit is global, like a provider's per-key limit.

| Setting | Env var / `PUT /config` field | Effect |
| --- | --- | --- |
| Latency | `MOCK_LATENCY_MS`, `MOCK_LATENCY_JITTER_MS` | Gaussian delay per request |
| Rate limit | `MOCK_RATE_LIMIT_RPS`, `MOCK_RATE_LIMIT_BURST` | token bucket; HTTP 429 with `Retry-After` |
| Errors | `MOCK_ERROR_RATE` | HTTP 500/503 |
| Non-determinism | `MOCK_VARIATION_RATE` | drop a fact, shuffle, jitter confidence |
| Seed | `seed` (PUT only) | reproducible randomness |

Counters: `GET /stats` (requests, ok, 429, 5xx, hits, misses, varied);
`POST /stats/reset`.

## 7. Configuration

Everything is set by environment variables (`common/config.py`). Compose
defaults can be overridden in `.env` (template: `.env.example`; git-ignored,
so API keys stay local). Host scripts read `.env` too; variables already set in
the shell win.

There are two LLM settings on purpose. `REAL_LLM_*` is the real model, used
once by `make record` to record the corpus and by `make llm-check`. `LLM_*` is
what the extractors call, by default the mock. The experiments therefore never
use API quota by accident. Pointing `LLM_*` at the real model runs the pipeline
live, which is useful for the demo.

Requests to the real LLM are throttled on the client (`*_RPM`, per process), so
recording stays under a free tier's per-minute limit instead of retrying into
429s. `make record` stops after 3 consecutive failed chunks (usually an
exhausted daily quota) and continues where it left off when run again.

| Group | Variables |
| --- | --- |
| Scaling | `EXTRACTOR_REPLICAS`, `WRITER_REPLICAS`, `CHUNK_PARTITIONS`, `FACT_PARTITIONS` |
| Pipeline LLM (default: mock) | `LLM_BASE_URL`, `LLM_MODEL`, `LLM_API_KEY`, `LLM_JSON_MODE`, `LLM_RPM`, `LLM_REASONING_EFFORT`, `LLM_TIMEOUT_S`, `LLM_MAX_RETRIES`, `LLM_TEMPERATURE` |
| Real LLM for recording (default: Gemini) | `REAL_LLM_BASE_URL`, `REAL_LLM_MODEL`, `REAL_LLM_API_KEY`, `REAL_LLM_JSON_MODE`, `REAL_LLM_RPM`, `REAL_LLM_REASONING_EFFORT` |
| Mock | `MOCK_*` |
| Idempotency | `USE_OUTPUT_STORE`, `PRODUCER_IDEMPOTENCE`, `IDEMPOTENT_WRITES`, `NEO4J_CONSTRAINTS` |
| Ordering | `CHUNK_KEY_MODE` (`chunk` / `report`) |
| Failure injection | `EXTRACTOR_/VALIDATOR_/WRITER_FAIL_POINT`, `…_FAIL_PROB` |

Ports on the host: Kafka 9094, Neo4j 7474/7687, mock LLM 8000, Kafka UI 8080 (optional).

## 8. How the experiments map onto the system [done]

Scripts in `experiments/` (`make exp-*`, see [experiments/README.md](../experiments/README.md)).
They drive the Compose stack from the host through `experiments/lib.py`:
reset with env overrides, `chunker --recorded`, poll consumer lag until every
stage has drained, then read Neo4j, the topics and mock `/stats`.

| Experiment | Turned knobs | Measured from |
| --- | --- | --- |
| Backpressure | `EXTRACTOR_REPLICAS`; mock rate limit and latency | lag per stage over time (committed offsets vs. high watermarks), drain time, chunks/s and facts/s, mock 429s, extractor DLQ |
| Duplicates | crash point × idempotency switches; mock `variation_rate` | `queries/duplicates.cypher`, redelivered and divergent extractions (`candidate-facts`), graph size, writer DLQ |
| Reprocessing | rules v1 → v2; rebuild vs. in-place replay | replay time, LLM calls (0), fact set compared with a fresh v2 ingestion, `queries/consistency.cypher` |
| Validation and quality | rule set v1 / v2 (offline, same validator code) | rejection reasons, accepted facts, precision on `eval/labels.csv` |

## 9. Known gaps and open decisions

- **[done] Graph after a rules change.** Two strategies, both in
  `experiments/reprocessing.py` (`make replay STRATEGY=…`): *rebuild* wipes the
  graph and replays; *in-place* replays into the live graph and then deletes
  the assertions of older rule versions and whatever only they supported. Both
  give the same fact set as a fresh ingestion with the new rules.
- **[done] Poison messages in the extractor.** A chunk whose LLM call fails for
  good goes to the DLQ instead of crashing the worker in a loop (§4.2).
  **[todo]** a script that re-publishes dead-lettered chunks.
- **[done] Naive write mode with constraints.** Constraints stay in Neo4j once
  created. With `IDEMPOTENT_WRITES=false` and constraints, a `CREATE` of an
  existing key goes to the DLQ (`constraint_violation`) instead of looping; to
  see the duplicates themselves, use `NEO4J_CONSTRAINTS=false` on a fresh graph
  (`make clean`), as the Duplicates experiment does.
- **[todo] Writer throughput.** One transaction per fact. Batching several
  messages per transaction (`UNWIND`) is the obvious improvement if the writer
  becomes the bottleneck.
- **[done] Metrics.** The experiment scripts derive everything from Kafka
  offsets (lag sampled every second), Neo4j counts and mock `/stats`; no
  separate metrics system.
- **[todo] Alias variation in the mock.** `vary()` does not yet replace names
  with ATT&CK aliases, which would exercise the normaliser under non-determinism.
- **[done] Model.** `gemini-3.5-flash-lite` through the OpenAI-compatible API,
  JSON mode accepted. The free tier's daily cap limited the recording to
  1,362 of 3,124 chunks over several days; the project uses the 101 fully
  recorded reports, within the assignment's 100–200.
- **[optional]** Dapr Pub/Sub variant; several concurrent writers with hot
  entities (`WRITER_REPLICAS`); Ordering experiment with `CHUNK_KEY_MODE=report`.
