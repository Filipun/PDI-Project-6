# Experiments

All scripts use the recorded LLM responses through the mock (`LLM_MODEL` in
`.env` names the recordings) and only the reports whose every chunk is
recorded (`chunker --recorded`). The Docker experiments **reset the stack**
(all topics, the graph and the stored outputs are deleted) before every run.
Results are appended to `experiments/results/<experiment>/runs.csv`, with
the hardware and configuration in `meta.json`. Shared code: `lib.py`.

| Experiment | Command | Varies | Measures |
| --- | --- | --- | --- |
| Validation & quality | `make exp-quality` (offline, seconds) | rule set v1 / v2 | proposed / accepted facts, rejection reasons, precision on `eval/labels.csv` |
| Backpressure | `make exp-backpressure` | extractor replicas, mock rate limit (latency 1 s) | drain time, chunks/s, facts/s, lag time series, HTTP 429, extractor DLQ |
| Duplicates | `make exp-duplicates` | idempotency mechanisms × crash point (mock variation 1.0) | `queries/duplicates.cypher`, redelivered / divergent extractions, graph size, writer DLQ |
| Reprocessing | `make exp-reprocessing` | rules v1 → v2: rebuild vs. in-place replay | replay time, LLM calls (0), same fact set as a fresh v2 ingestion, consistency checks |

Options go through `ARGS`, e.g.

    make exp-backpressure ARGS="--replicas 1,2,4,8 --rate-limits 0,2 --reports 10 --repeats 3"
    make exp-duplicates   ARGS="--configs all_on,no_store --faults none,extractor --repeats 3"
    make exp-reprocessing ARGS="--reports 10 --repeats 3"

`--help` of each script explains every option and output column.

## Durations (Apple M4, 16 GB, defaults)

| Experiment | One run | Default matrix × 3 repeats |
| --- | --- | --- |
| quality | – | ~5 s |
| backpressure | 40 s reset + drain (10 reports ≈ 110 chunks: ~110 s at 1 replica) | ~40 min |
| duplicates | ~1–2 min | 5 configs × 4 faults × 3 = 60 runs, ~1.5 h: use a subset |
| reprocessing | ~2 min for 3 ingestions | ~10 min |

## Notes

- **Duplicates.** `no_merge` with constraints on: the second CREATE of an
  existing entity violates the uniqueness constraint; the writer sends the
  fact to the DLQ (`stage=writer, reason=constraint_violation`) instead of
  blocking the partition forever, so the graph has no duplicates but loses
  facts (`dlq_writer`). `all_off` shows the duplicates themselves.
  `PRODUCER_IDEMPOTENCE` is not in the matrix: it only matters for broker-level
  retries (lost acks), which this setup does not inject.
- **Reprocessing.** The candidate-facts topic keeps every raw LLM output
  (retention -1), so a rules change needs no LLM call. `make replay` does the
  same on the running system. ASSERTS edges are keyed by extraction and
  rules version, so an in-place replay adds the new version's assertions and
  the cleanup deletes the older ones (`reprocessing.py`, `CLEANUP`).
