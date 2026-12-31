"""Failure injection for the Duplicates experiment.

Set FAIL_POINT to one of the named points and FAIL_PROB to a probability; the
process then exits abruptly (no cleanup, no offset commit) at that point.

    extractor: after_llm, after_produce
    validator: after_produce
    writer:    after_write
"""
from __future__ import annotations

import logging
import os
import random

from . import config

log = logging.getLogger(__name__)


def maybe_crash(point: str) -> None:
    if config.FAIL_POINT == point and random.random() < config.FAIL_PROB:
        log.error("injected crash at %s", point)
        logging.shutdown()
        os._exit(1)
