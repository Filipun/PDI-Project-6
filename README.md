# Stream Ingestion of LLM-Extracted Facts into a Knowledge Graph

PDI Project 6 (VUT FIT), Filip Polomski (xpolom00). CISA threat reports → LLM
extraction → Kafka pipeline → Neo4j knowledge graph, with experiments on
backpressure, duplicates, reprocessing and validation quality.

- Technical report: [dokumentace.pdf](dokumentace.pdf) (source `docs/report/report.tex`)
- Assignment: [docs/assignment.md](docs/assignment.md)
- Design details: [docs/architecture.md](docs/architecture.md), LLM error analysis: [docs/quality.md](docs/quality.md)

**Stack:** Apache Kafka 3.9 (KRaft, single broker), Neo4j 5.26, Redis 7,
Python 3.12 services, Docker Compose. The LLM is called through an
OpenAI-compatible API: the responses were recorded with Gemini 3.5 Flash Lite,
and the system and all experiments replay them through a mock LLM.

## Architecture

```text
data/corpus ─► chunker ─► [chunks] ─► extractor ×N ─► [candidate-facts] ─► validator ─► [facts] ─► writer ─► Neo4j
                                        │    ▲                               │ + alias normaliser
                                        ▼    │                               └──────► [dlq]
                               LLM (mock-llm / real API)
                               Redis: stored outputs keyed by
                               (report hash, chunk id, model, prompt version)
```

| Topic | Partitions | Key | Message (`services/common/messages.py`) |
| --- | --- | --- | --- |
| `chunks` | 16 | chunk key | `ChunkMsg` |
| `candidate-facts` | 4 | chunk key | `CandidateMsg`: raw LLM output + chunk |
| `facts` | 4 | fact id | `FactMsg`: normalised fact + provenance |
| `dlq` | 1 | chunk key | `RejectedMsg`: stage, reason code, payload |

All consumers commit offsets manually after their output is acknowledged
(at-least-once). Idempotency mechanisms, each switchable for the Duplicates
experiment: stored LLM outputs (`USE_OUTPUT_STORE`), `MERGE` instead of
`CREATE` (`IDEMPOTENT_WRITES`), uniqueness constraints (`NEO4J_CONSTRAINTS`),
idempotent producer (`PRODUCER_IDEMPOTENCE`).

Graph model:

```text
(:Report)-[:HAS_CHUNK]->(:Chunk)-[:ASSERTS {model, prompt_version, validator_version, confidence, evidence, ...}]->(:Fact {fact_id, relation})
(:Fact)-[:SUBJECT]->(:Entity {key, type, name})   (:Fact)-[:OBJECT]->(:Entity)
(:Entity)-[:USES|EXPLOITS|ALIAS_OF|ATTRIBUTED_TO]->(:Entity)      direct edge for simple queries
```

## Requirements

- Docker Desktop or Docker Engine with Compose v2.24+, about 8 GB of memory for Docker
- Python 3.11+ and `make` (the scripts run in a local `.venv` that `make` creates)
- only for rebuilding the PDF: a TeX distribution with `latexmk` (TeX Live / MacTeX)

Measured on Apple M4, 16 GB RAM, macOS, Docker 28.4 (10 CPUs, 8 GB for Docker).

Everything needed is in the repository: the corpus (`data/corpus/`), the
ATT&CK alias table (`data/aliases/`) and the recorded LLM responses
(`recordings/`). No API key and no download is needed.

## Step by step

### 1. Set up and test (2 min)

```bash
git clone git@github.com:Filipun/PDI-Project-6.git && cd PDI-Project-6
cp .env.example .env          # optional: without it every setting has the same default
make venv test                # local Python env + 40 unit tests
```

### 2. Run the whole system

```bash
make up                       # Kafka, Neo4j, Redis, mock LLM, extractor ×2, validator, writer
make ui                       # optional: Kafka UI on http://localhost:8080
make ingest                   # publish all fully recorded reports: 101 reports, 1,359 chunks
make wait                     # block until every stage has processed everything
make check consistency stats  # duplicate checks (all 0), consistency checks (all 0), graph statistics
make dlq                      # rejected facts with their reason
```

The mock answers like the real API, with 2 s latency by default, so the full
ingestion takes about 25 minutes with 2 extractors. For a fast run (about
2 minutes) start the system with a lower latency and more extractors:

```bash
MOCK_LATENCY_MS=300 MOCK_LATENCY_JITTER_MS=100 EXTRACTOR_REPLICAS=4 make up
```

Result: 964 facts, 625 entities, 1,091 `ASSERTS` edges, 0 duplicates.

- Neo4j Browser: http://localhost:7474 (user `neo4j`, password `pdi-password`)
- Kafka UI: http://localhost:8080 (after `make ui`)
- Mock LLM: http://localhost:8000/stats (requests, HTTP 429, hits), http://localhost:8000/config

Other useful commands:
- `make logs`: pipeline logs.
- `make lag`: consumer lag.
- `make scale N=8`: set the number of extractors.
- `make ingest ARGS="--report aa22-321a"`: ingest one report.
- `make down`: stop and keep the data.
- `make clean`: stop and delete all data. The recordings in `recordings/` are never touched.

### 3. Reproduce the experiments

The three Docker experiments **reset the stack** (topics, graph and stored
outputs are deleted) before every run. Each measurement is repeated 3 times.
Results are **appended** to `experiments/results/<experiment>/runs.csv`
together with the hardware and configuration (`meta.json`). The committed
results are the ones in the report; to measure from scratch, first delete
the experiment's folder in `experiments/results/`.

| Result in the report | Command (exactly as used for the report) | Duration |
| --- | --- | --- |
| Validation and quality (§7.2) | `make exp-quality` | seconds, no Docker |
| Reprocessing (§7.5) | `make exp-reprocessing` | ~10 min |
| Backpressure (§7.3) | `make exp-backpressure` | ~35 min |
| Duplicates (§7.4) | `make exp-duplicates ARGS="--configs all_on,no_store,no_merge,all_off --faults none,extractor,writer"` | ~40 min |
| Graph statistics (§7.1) | `make clean up ingest wait graph-stats` | ~25 min (2 min with the fast settings above) |

`make exp-quality` also creates the labelling sheet `eval/labels.csv`, but
only if it does not exist yet. The committed sheet is hand-labelled: 121
facts from 10 reports. To view or relabel it, run `make label`; see
[eval/README.md](eval/README.md). For the options of each experiment, use
`ARGS="--help"` or see [experiments/README.md](experiments/README.md).

### 4. Plots, tables and the report

```bash
make plots          # experiments/results -> docs/report/img/*.pdf, docs/report/generated/*.tex
make dokumentace    # plots + LaTeX build -> ./dokumentace.pdf
make zip            # xpolom00.zip: every committed file (git archive of HEAD)
```

All figures and tables in the report are generated by `experiments/plots.py`
from the raw measurements; nothing is copied by hand.

## Live demo

The demo shows three things:
- a new report ingested live, with provenance,
- a crashing writer that creates no duplicates,
- a rejected fact in the DLQ.

First, prepare the graph with all but two of the recorded reports:

```bash
make clean
MOCK_LATENCY_MS=300 EXTRACTOR_REPLICAS=4 make up && make ui
make ingest ARGS="--recorded --limit 99" && make wait
curl -s -X PUT localhost:8000/config -H 'content-type: application/json' -d '{"latency_ms": 2000}'
make scale N=2
```

1. **New report live:** run `make ingest ARGS="--report aa22-320a"` and watch
   the lag of `extractors` in Kafka UI. In Neo4j the fact *Mimikatz USES LSASS
   Memory* is still one node, but it now has two `ASSERTS` edges, from reports
   aa20-258a and aa22-320a:
   ```cypher
   MATCH (r:Report)-[:HAS_CHUNK]->(c)-[a:ASSERTS]->(f:Fact {fact_id:'b0b2ba5bc1208a0203dbb3fda1bcc004'})-[:SUBJECT|OBJECT]->(e)
   RETURN r, c, a, f, e
   ```
2. **Crashing worker:** the writer crashes after it writes to Neo4j but before
   it commits the offset. Docker restarts it and Kafka redelivers the message.
   ```bash
   WRITER_FAIL_POINT=after_write WRITER_FAIL_PROB=0.05 docker compose up -d writer
   make ingest ARGS="--report aa22-321a"
   docker inspect -f '{{.RestartCount}}' pdi-kg-writer-1     # after a restart:
   docker compose up -d writer                                # turn the crashes off again
   make wait check consistency                                # all 0
   ```
   Each crash stalls the writer group for about 45 s, until Kafka's session
   timeout expires.
3. **DLQ:** `make dlq | grep aa22-321a` shows `"reason": "unknown_entity"`,
   `object Technique 'T1562' not in ATT&CK`.

## Recording real LLM responses (not needed to reproduce)

The mock LLM replays `recordings/`. These were recorded once with the real
model, configured by `REAL_LLM_*` in `.env` (any OpenAI-compatible API works;
see `.env.example`). The pipeline itself always uses the mock (`LLM_*`).

```bash
# in .env: REAL_LLM_API_KEY=<key from https://aistudio.google.com/apikey>
make llm-check ARGS="--models"    # list models, then set REAL_LLM_MODEL in .env
make llm-check                    # one chunk -> LLM -> validator
make record                       # resumable: after a quota stop, re-run to continue
```

`REAL_LLM_RPM` throttles the requests (default 5 per minute). The free tier's
daily cap allowed about 450 chunks a day. Over several days, 1,362 of the
corpus' 3,124 chunks were recorded. That is 101 complete reports, which the
system and the experiments use.

## Data

- `data/corpus/`: 177 CISA Cybersecurity Advisories (text, source URL,
  download date, hashes), downloaded 2026-12-23 to 2026-12-29;
  `manifest.json` records the download. Public U.S. government information.
- `data/aliases/`: MITRE ATT&CK Enterprise 20.1 alias table (version and
  SHA-256 of the bundle in the files' `meta`).
- `make data` re-downloads both from the pinned list `data/cisa_reports.tsv`.
  The raw pages (57 MB) go to `data/raw/`, which is git-ignored. See [data/README.md](data/README.md).

## Repository layout

| Path | Content |
| --- | --- |
| `docker-compose.yml`, `.env.example` | deployment of the whole system |
| `services/common/` | config, message contracts, Kafka loop, chunking, prompt, LLM client, output store, normalisation, failure injection |
| `services/chunker/` | reports → `chunks` (one-shot job) |
| `services/extractor/` | `chunks` → LLM → `candidate-facts` (retries, DLQ) |
| `services/validator/` | `candidate-facts` → `facts` / `dlq`, alias normaliser; rules `config/validator-rules.yaml` (v2), `config/validator-rules.v1.yaml` (v1) |
| `services/writer/` | `facts` → Neo4j (`MERGE`), schema and constraints in `schema.cypher` |
| `services/mock_llm/` | replays recordings with configurable latency, rate limit, errors, variation |
| `scripts/data/` | corpus and alias table download |
| `scripts/record_llm.py`, `scripts/llm_check.py` | recording real LLM responses |
| `data/` | corpus, alias table, pinned report list |
| `recordings/` | recorded LLM responses (`gemini-3.5-flash-lite/v1.jsonl`) |
| `queries/` | Cypher checks: duplicates, consistency, statistics |
| `experiments/` | experiment scripts (`make exp-*`), `plots.py`, raw results in `results/` |
| `eval/` | hand-labelled evaluation sample `labels.csv`, labelling tool |
| `tests/` | unit tests (`make test`) |
| `docs/` | assignment, architecture, quality analysis, report source (`docs/report/`) |
| `dokumentace.pdf` | the technical report |
