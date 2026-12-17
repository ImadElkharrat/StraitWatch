"""Serving PostgreSQL (pg-meta / serving) writer used from Spark drivers: small row sets only (vault, DQ results)."""
from __future__ import annotations

import os

from straitwatch.common.config import read_secret


class ServingDB:
    def __init__(self, host: str | None = None, port: int | None = None):
        import psycopg2

        self.conn = psycopg2.connect(host=host or os.environ.get("SERVING_PG_HOST", "pg-meta"),
                                     port=port or int(os.environ.get("SERVING_PG_PORT", "5432")),
                                     user=os.environ.get("SERVING_PG_USER", "meta"), dbname="serving",
                                     password=read_secret("pg_meta_password"))
        self.conn.autocommit = True

    def insert_dq(self, row: dict) -> None:
        cols = list(row)
        with self.conn.cursor() as cur:
            cur.execute(f"INSERT INTO ops.dq_results ({', '.join(cols)}) VALUES ({', '.join(['%s'] * len(cols))})",
                        [row[c] for c in cols])

    def upsert_vault(self, rows: list[tuple]) -> int:
        """rows: (vessel_token, mmsi, imo, name, callsign, seen_ts). Keeps the first non-null identity values."""
        if not rows:
            return 0
        from psycopg2.extras import execute_values

        with self.conn.cursor() as cur:
            execute_values(cur, """
                INSERT INTO vault.vessel_identity (vessel_token, mmsi, imo, name, callsign, first_seen, last_seen)
                SELECT t.vessel_token, t.mmsi, t.imo, t.name, t.callsign, t.seen, t.seen
                FROM (VALUES %s) AS t(vessel_token, mmsi, imo, name, callsign, seen)
                ON CONFLICT (vessel_token) DO UPDATE SET
                    imo = COALESCE(EXCLUDED.imo, vault.vessel_identity.imo),
                    name = COALESCE(EXCLUDED.name, vault.vessel_identity.name),
                    callsign = COALESCE(EXCLUDED.callsign, vault.vessel_identity.callsign),
                    first_seen = LEAST(vault.vessel_identity.first_seen, EXCLUDED.first_seen),
                    last_seen = GREATEST(vault.vessel_identity.last_seen, EXCLUDED.last_seen)""",
                           rows, template="(%s, %s::bigint, %s::bigint, %s, %s, %s::timestamp)")
        return len(rows)

    def execute(self, sql: str, args=()) -> None:
        with self.conn.cursor() as cur:
            cur.execute(sql, args)

    def upsert(self, table: str, cols: list[str], keys: list[str], rows: list[tuple]) -> int:
        """Generic INSERT … ON CONFLICT (keys) DO UPDATE for small batches from a Spark driver."""
        if not rows:
            return 0
        from psycopg2.extras import execute_values

        upd = ", ".join(f"{c} = EXCLUDED.{c}" for c in cols if c not in keys)
        with self.conn.cursor() as cur:
            execute_values(cur, f"INSERT INTO {table} ({', '.join(cols)}) VALUES %s "
                                f"ON CONFLICT ({', '.join(keys)}) DO UPDATE SET {upd}", rows)
        return len(rows)

    def heartbeat(self, query: str, batch_id: int, rows: int) -> None:
        self.execute("""INSERT INTO ops.pipeline_heartbeat (query, batch_id, rows, updated_at)
                        VALUES (%s, %s, %s, now() AT TIME ZONE 'utc')
                        ON CONFLICT (query) DO UPDATE SET batch_id = EXCLUDED.batch_id, rows = EXCLUDED.rows,
                                                          updated_at = EXCLUDED.updated_at""", (query, batch_id, rows))

    def alert(self, source: str, severity: str, message: str, details: str | None = None) -> None:
        self.execute("INSERT INTO ops.alerts (source, severity, message, details) VALUES (%s, %s, %s, %s)",
                     (source, severity, message, details))
