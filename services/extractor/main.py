"""Extraction worker: chunks -> LLM -> candidate-facts.

Run several replicas (one consumer group); parallelism is capped by the number
of partitions of the "chunks" topic.

Idempotency under non-determinism: the LLM output is stored under the
extraction key; a redelivered chunk reuses it instead of calling the LLM again
(disable with USE_OUTPUT_STORE=false for the Duplicates experiment).

Poison messages: if the LLM call fails for good (retries exhausted, or the
request itself is rejected), the chunk goes to the DLQ with stage "extractor"
and its offset is committed, so one bad chunk cannot block a partition in a
crash-restart loop. The DLQ payload is the original ChunkMsg, so the chunk can
be re-published to "chunks" later. Infrastructure errors (Kafka, Redis, a wrong
LLM key/URL) still crash the worker, because retrying after a restart is right there.
"""
from __future__ import annotations

from typing import Optional, Union

from common import config
from common.faults import maybe_crash
from common.kafka_io import make_consumer, make_producer, run_loop
from common.llm_client import LLMClient, LLMFailed
from common.logging_setup import setup
from common.messages import CandidateMsg, ChunkMsg, RejectedMsg, decode, encode, extraction_key
from common.output_store import OutputStore
from common.prompt import PROMPT_VERSION, build_messages

log = setup("extractor")


def extract(chunk: ChunkMsg, llm: LLMClient, store: Optional[OutputStore]) -> Union[CandidateMsg, RejectedMsg]:
    """Candidate for the validator, or a DLQ record if the LLM call failed for good."""
    key = extraction_key(chunk.report_hash, chunk.chunk_id, llm.model, PROMPT_VERSION)

    output = store.get(key) if store else None
    from_store, latency = output is not None, None
    if output is None:
        try:
            output, latency = llm.complete(build_messages(chunk.text))
        except LLMFailed as e:
            # nothing is stored: a later re-drive of this chunk calls the LLM again
            return RejectedMsg(
                stage="extractor", reason=e.reason, detail=f"{e.detail} (after {e.attempts} attempts)",
                report_id=chunk.report_id, chunk_id=chunk.chunk_id, extraction_key=key,
                model=llm.model, prompt_version=PROMPT_VERSION, payload=chunk.model_dump_json(),
            )
        if store:
            output = store.put_if_absent(key, output)

    return CandidateMsg(
        chunk=chunk, model=llm.model, prompt_version=PROMPT_VERSION,
        extraction_key=key, raw_output=output, from_store=from_store, llm_latency_ms=latency,
    )


def main() -> None:
    llm = LLMClient()
    store = OutputStore() if config.USE_OUTPUT_STORE else None
    producer = make_producer("extractor")
    consumer = make_consumer("extractors", [config.TOPIC_CHUNKS])
    log.info("model=%s prompt=%s store=%s llm=%s", llm.model, PROMPT_VERSION, bool(store), config.LLM_BASE_URL)

    def handle(msg) -> None:
        chunk = decode(ChunkMsg, msg.value())
        result = extract(chunk, llm, store)
        if isinstance(result, RejectedMsg):
            log.warning("%s dead-lettered: %s %s", chunk.chunk_key, result.reason, result.detail)
            producer.produce(config.TOPIC_DLQ, key=chunk.chunk_key.encode(), value=encode(result))
            producer.flush()
            return                      # run_loop commits the offset: the chunk is not retried
        maybe_crash("after_llm")
        producer.produce(config.TOPIC_CANDIDATES, key=chunk.chunk_key.encode(), value=encode(result))
        producer.flush()
        maybe_crash("after_produce")   # output sent, offset not committed -> redelivery
        log.debug("%s done (store=%s, %.0f ms)", chunk.chunk_key, result.from_store, result.llm_latency_ms or 0)

    run_loop(consumer, handle, producer)


if __name__ == "__main__":
    main()
