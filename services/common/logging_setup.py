from __future__ import annotations

import logging
import socket

from . import config


def setup(service: str) -> logging.Logger:
    logging.basicConfig(
        level=config.LOG_LEVEL,
        format=f"%(asctime)s {service}@{socket.gethostname()} %(levelname)s %(name)s: %(message)s",
    )
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("neo4j").setLevel(logging.WARNING)
    return logging.getLogger(service)
