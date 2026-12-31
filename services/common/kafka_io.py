"""Kafka helpers implementing at-least-once processing.

Offsets are committed manually and only after the outputs of a message have
been acknowledged by the broker (producer.flush()). A crash between producing
and committing therefore re-delivers the message: duplicates are possible and
the downstream stages must be idempotent. That is exactly what the project studies.
"""
from __future__ import annotations

import logging
import signal
from typing import Callable, Iterable, Optional

from confluent_kafka import Consumer, Message, Producer

from . import config

log = logging.getLogger(__name__)


def make_producer(client_id: str) -> Producer:
    return Producer({
        "bootstrap.servers": config.KAFKA_BOOTSTRAP,
        "client.id": client_id,
        "acks": "all",
        "enable.idempotence": config.PRODUCER_IDEMPOTENCE,
        "linger.ms": 5,
    })


def make_consumer(group_id: str, topics: Iterable[str], **overrides) -> Consumer:
    conf = {
        "bootstrap.servers": config.KAFKA_BOOTSTRAP,
        "group.id": group_id,
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
        # LLM calls can take long; do not get kicked out of the group while waiting
        "max.poll.interval.ms": 600_000,
        **overrides,
    }
    consumer = Consumer(conf)
    consumer.subscribe(list(topics))
    return consumer


def run_loop(consumer: Consumer, handle: Callable[[Message], None], producer: Optional[Producer] = None) -> None:
    """poll -> handle -> flush outputs -> commit. An exception in handle() ends the
    process without committing, so the message is redelivered after restart."""
    running = True

    def stop(*_):
        nonlocal running
        running = False

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    try:
        while running:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                log.warning("consumer error: %s", msg.error())
                continue
            handle(msg)
            if producer is not None:
                remaining = producer.flush(30)
                if remaining:
                    raise RuntimeError(f"{remaining} messages not delivered, not committing")
            consumer.commit(message=msg, asynchronous=False)
    finally:
        consumer.close()
