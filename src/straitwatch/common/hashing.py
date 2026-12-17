"""Pseudonymisation token (plan §7.1): first 16 hex chars of SHA-256(pepper|value).

The same formula is used for Bronze `mmsi_token` and Silver `vessel_token`, so one token addresses every layer.
`token_py` (pure Python) and `token_col` (Spark Column) MUST give identical results — this is unit-tested.
"""
from __future__ import annotations

import hashlib

TOKEN_LEN = 16


def token_py(pepper: str, value: str | int | None) -> str | None:
    if value is None:
        return None
    return hashlib.sha256(f"{pepper}|{value}".encode()).hexdigest()[:TOKEN_LEN]


def token_col(pepper: str, col):
    """Spark Column version. `col` is a column name or Column; NULL in → NULL out."""
    from pyspark.sql import functions as F

    c = F.col(col) if isinstance(col, str) else col
    return F.when(c.isNotNull(),
                  F.substring(F.sha2(F.concat_ws("|", F.lit(pepper), c.cast("string")), 256), 1, TOKEN_LEN))
