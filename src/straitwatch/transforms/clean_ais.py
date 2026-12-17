"""T4.2 — clean parsed AIS positions (plan §4.2, B6). Shared by streaming and batch (D5). ANSI-safe on dirty data.

Sentinels ("not available") → NULL:  lat 91, lon 181, SOG 102.3, COG 360, heading 511, nav status 15, ROT -128.
Values that are *invalid* rather than "not available" (e.g. lat 95.5) are KEPT so the blocking quality gate sees them
and the row is quarantined with a reason — silently nulling them would hide bad data.
"""
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from straitwatch.common.geo import zone_id_col
from straitwatch.common.hashing import token_col

TS_RE = r"^(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}(?:\.\d{1,6})?)"  # trims digits beyond 6 and the zone text
MMSI_RE = r"^[2-7]\d{8}$"

# Blocking rules — the SAME rules are declared as Great Expectations in quality/suites.py (kept in sync by tests).
# A function (not a module constant): Spark Columns need an active session when they are built.
def blocking_rules() -> dict:
    return {
        "parse_error": ~F.col("parse_ok"),
        "invalid_mmsi": ~F.coalesce(F.col("mmsi").rlike(MMSI_RE), F.lit(False)),
        "missing_event_ts": F.col("event_ts").isNull(),
        "missing_position": F.col("lat").isNull() | F.col("lon").isNull(),
        "lat_out_of_range": ~F.coalesce(F.col("lat").between(-90, 90), F.lit(True)),
        "lon_out_of_range": ~F.coalesce(F.col("lon").between(-180, 180), F.lit(True)),
    }


def ship_type_group(code_col):
    """AIS ship type code → analysis group (ITU-R M.1371)."""
    c = F.col(code_col) if isinstance(code_col, str) else code_col
    return (F.when(c.isNull(), F.lit("UNKNOWN"))
            .when(c == 30, "FISHING")
            .when(c.isin(31, 32, 52), "TUG")
            .when(c.isin(50, 51, 53, 54, 55, 58), "SERVICE")   # pilot, SAR, port tender, anti-pollution, law, medical
            .when(c.isin(36, 37), "PLEASURE")
            .when(c.between(40, 49), "HIGH_SPEED")
            .when(c.between(60, 69), "PASSENGER")
            .when(c.between(70, 79), "CARGO")
            .when(c.between(80, 89), "TANKER")
            .otherwise("OTHER"))


def parse_event_ts(col="time_utc_raw"):
    # try_to_timestamp, not to_timestamp: the latter raises on unparsable input when ANSI is on (plan rule 10)
    return F.try_to_timestamp(F.regexp_extract(F.coalesce(F.col(col), F.lit("")), TS_RE, 1))


def clean_positions(df: DataFrame, pepper: str, zones: dict) -> DataFrame:
    """Input: parse_ais contract. Output: Silver position columns + `mmsi` (transient, never written) + dq_reasons."""
    out = (df
           .withColumn("event_ts", parse_event_ts())
           .withColumn("event_date", F.to_date("event_ts"))
           .withColumn("lat", F.when(F.col("lat_raw") != 91, F.col("lat_raw")))          # 91 = not available
           .withColumn("lon", F.when(F.col("lon_raw") != 181, F.col("lon_raw")))         # 181 = not available
           .withColumn("sog_kn", F.when((F.col("sog_raw") >= 0) & (F.col("sog_raw") < 102.3), F.col("sog_raw")))
           .withColumn("cog_deg", F.when((F.col("cog_raw") >= 0) & (F.col("cog_raw") < 360), F.col("cog_raw")))
           .withColumn("heading_deg", F.when(F.col("hdg_raw").between(0, 359), F.col("hdg_raw")))
           .withColumn("nav_status", F.when(F.col("nav_status_raw").between(0, 14), F.col("nav_status_raw")))
           .withColumn("rot", F.when(F.col("rot_raw") != -128, F.col("rot_raw")))
           .withColumn("flag_mid", F.when(F.col("mmsi").rlike(MMSI_RE), F.substring("mmsi", 1, 3)))
           .withColumn("vessel_token", token_col(pepper, "mmsi"))
           # deterministic id: the same message received by several stations collapses to one msg_id;
           # an unparsable payload has no fields → its id is the hash of the raw payload (bad rows stay distinct)
           .withColumn("msg_id", F.when(~F.col("parse_ok"), F.sha2(F.coalesce(F.col("payload"), F.lit("")), 256))
                       .otherwise(F.sha2(F.concat_ws("|", F.coalesce(F.col("mmsi"), F.lit("")),
                                                    F.coalesce(F.col("event_ts").cast("string"), F.lit("")),
                                                    F.coalesce(F.col("lat_raw").cast("string"), F.lit("")),
                                                    F.coalesce(F.col("lon_raw").cast("string"), F.lit("")),
                                                    F.coalesce(F.col("msg_type"), F.lit(""))), 256)))
           .withColumn("zone_id", zone_id_col(zones)))
    rules = {k: v for k, v in blocking_rules().items() if k != "parse_error"}
    reasons = F.array_compact(F.array(*[F.when(cond, F.lit(name)) for name, cond in rules.items()]))
    # an unparsable payload has no fields: 'parse_error' is its only (and sufficient) reason
    return out.withColumn("dq_reasons", F.when(~F.col("parse_ok"), F.array(F.lit("parse_error"))).otherwise(reasons))


SILVER_POSITION_COLS = ["msg_id", "vessel_token", "msg_type", "event_ts", "event_date", "lat", "lon", "sog_kn",
                        "cog_deg", "heading_deg", "nav_status", "rot", "flag_mid", "zone_id", "ship_type_group",
                        "ingest_ts", "source"]
