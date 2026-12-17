"""Single logging format for jobs (UTC timestamps)."""
from __future__ import annotations

import logging
import time


def get_logger(name: str, level: int = logging.INFO) -> logging.Logger:
    root = logging.getLogger()
    if not root.handlers:
        h = logging.StreamHandler()
        fmt = logging.Formatter("%(asctime)sZ %(levelname)s %(name)s %(message)s", "%Y-%m-%dT%H:%M:%S")
        fmt.converter = time.gmtime
        h.setFormatter(fmt)
        root.addHandler(h)
        root.setLevel(level)
    return logging.getLogger(name)
