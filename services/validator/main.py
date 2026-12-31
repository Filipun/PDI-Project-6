"""Validator + alias normaliser: candidate-facts -> facts / dlq.

For the Reprocessing experiment: change config/validator-rules.yaml (and its
version), reset this consumer group's offsets and restart; see Makefile `replay`.
"""
from __future__ import annotations

from common import config
from common.faults import maybe_crash
from common.kafka_io import make_consumer, make_producer, run_loop
from common.logging_setup import setup
from common.messages import CandidateMsg, decode, encode
from common.normalise import AliasResolver
from validator.logic import Rules, Validator

log = setup("validator")


def main() -> None:
    rules = Rules.load(config.RULES_PATH)
    validator = Validator(rules, AliasResolver(config.ALIAS_INDEX_PATH))
    producer = make_producer("validator")
    consumer = make_consumer("validators", [config.TOPIC_CANDIDATES])
    log.info("rules version %s, ATT&CK %s", rules.version, validator.aliases.version)

    def handle(msg) -> None:
        cand = decode(CandidateMsg, msg.value())
        res = validator.validate(cand)
        for fact in res.facts:
            # key by fact id: the same fact always goes to the same partition / writer
            producer.produce(config.TOPIC_FACTS, key=fact.fact_id.encode(), value=encode(fact))
        for rej in res.rejected:
            producer.produce(config.TOPIC_DLQ, key=cand.chunk.chunk_key.encode(), value=encode(rej))
        producer.flush()
        maybe_crash("after_produce")
        log.debug("%s: %d valid, %d rejected", cand.chunk.chunk_key, len(res.facts), len(res.rejected))

    run_loop(consumer, handle, producer)


if __name__ == "__main__":
    main()
