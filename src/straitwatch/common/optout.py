"""Opposition list (GDPR Art. 17 / 21): a subject erased once must not be re-ingested.

`vault.subject_optout` (serving DB) holds the pseudonymous tokens of erased subjects (no MMSI, no name). Every writer of
personal AIS data filters on it: the Bronze stream (read once per micro-batch, so a new entry is effective within one
trigger), the recordings and DMA landing loaders, and Silver (defence in depth). Fail-closed: if the list cannot be
read, the batch fails and is retried; data is never written unfiltered.
"""
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def load_tokens(serving=None) -> list[str]:
    from straitwatch.common.pg import ServingDB

    db = serving or ServingDB()
    with db.conn.cursor() as cur:
        cur.execute("SELECT subject_token FROM vault.subject_optout")
        return sorted(r[0] for r in cur.fetchall())


def drop_optout(df: DataFrame, tokens: list[str], col: str = "mmsi_token") -> DataFrame:
    """Rows whose token is on the list are removed; rows without a token (no MMSI) are kept."""
    if not tokens:
        return df
    c = F.col(col)
    return df.filter(c.isNull() | ~c.isin(list(tokens)))
