"""T4.1 — parse raw AIS (Bronze) into typed intermediate columns. Shared by streaming and batch (plan D5).

Two input formats, ONE output contract (the input of clean_ais.clean_positions):
  parse_positions(bronze.ais_raw)    aisstream JSON  (PositionReport / StandardClassB / ExtendedClassB)
  parse_dma_positions(bronze.ais_history_dk)  DMA CSV (Class A / Class B rows)
→ columns: parse_ok, msg_type, mmsi (string), time_utc_raw ('yyyy-MM-dd HH:mm:ss[.ffffff]'), lat_raw, lon_raw,
  sog_raw, cog_raw, hdg_raw, nav_status_raw, rot_raw, + Bronze lineage columns.
Statics (ShipStaticData / StaticDataReport / ExtendedClassB) are parsed by parse_statics.
Field names follow aisstream's message models (verified on our recordings, 18/11/2026).
"""
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

POSITION_TYPES = ("PositionReport", "StandardClassBPositionReport", "ExtendedClassBPositionReport")
STATIC_TYPES = ("ShipStaticData", "StaticDataReport", "ExtendedClassBPositionReport")
_DIM = "Dimension STRUCT<A: INT, B: INT, C: INT, D: INT>"
AIS_SCHEMA = (
    "MessageType STRING, "
    "MetaData STRUCT<MMSI: BIGINT, ShipName: STRING, latitude: DOUBLE, longitude: DOUBLE, time_utc: STRING>, "
    "Message STRUCT<"
    "PositionReport: STRUCT<UserID: BIGINT, Latitude: DOUBLE, Longitude: DOUBLE, Sog: DOUBLE, Cog: DOUBLE, "
    "TrueHeading: INT, NavigationalStatus: INT, RateOfTurn: INT, Valid: BOOLEAN>, "
    "StandardClassBPositionReport: STRUCT<UserID: BIGINT, Latitude: DOUBLE, Longitude: DOUBLE, Sog: DOUBLE, "
    "Cog: DOUBLE, TrueHeading: INT, Valid: BOOLEAN>, "
    "ExtendedClassBPositionReport: STRUCT<UserID: BIGINT, Latitude: DOUBLE, Longitude: DOUBLE, Sog: DOUBLE, "
    f"Cog: DOUBLE, TrueHeading: INT, Name: STRING, Type: INT, {_DIM}, Valid: BOOLEAN>, "
    "ShipStaticData: STRUCT<UserID: BIGINT, ImoNumber: BIGINT, Name: STRING, CallSign: STRING, Type: INT, "
    f"{_DIM}, MaximumStaticDraught: DOUBLE, Destination: STRING, "
    "Eta: STRUCT<Month: INT, Day: INT, Hour: INT, Minute: INT>, Valid: BOOLEAN>, "
    "StaticDataReport: STRUCT<UserID: BIGINT, PartNumber: BOOLEAN, ReportA: STRUCT<Name: STRING, Valid: BOOLEAN>, "
    f"ReportB: STRUCT<CallSign: STRING, ShipType: INT, {_DIM}, Valid: BOOLEAN>, Valid: BOOLEAN>"
    ">"
)
LINEAGE = ["kafka_topic", "kafka_partition", "kafka_offset", "source_file", "ingest_ts", "source", "payload",
           "mmsi_token"]


def parse_envelope(bronze: DataFrame) -> DataFrame:
    """payload → struct `j`; parse_ok = JSON parsed and MessageType present. ANSI-safe (from_json is PERMISSIVE)."""
    j = F.from_json("payload", AIS_SCHEMA)
    return (bronze.withColumn("j", j)
            .withColumn("parse_ok", F.col("j").isNotNull() & F.col("j.MessageType").isNotNull())
            .withColumn("msg_type", F.col("j.MessageType")))


def _pos_field(field: str):
    """First non-null value of `field` among the three position message bodies."""
    return F.coalesce(*[F.col(f"j.Message.{t}.{field}") for t in POSITION_TYPES])


def _keep(df: DataFrame) -> list:
    return [c for c in LINEAGE if c in df.columns]


def parse_positions(bronze: DataFrame) -> DataFrame:
    """Position reports + unparsable rows (parse_ok = false, kept so they can be quarantined)."""
    env = parse_envelope(bronze)
    rows = env.filter(~F.col("parse_ok") | F.col("msg_type").isin(*POSITION_TYPES))
    return rows.select(
        *_keep(env), "parse_ok", "msg_type",
        F.coalesce(_pos_field("UserID"), F.col("j.MetaData.MMSI")).cast("string").alias("mmsi"),
        F.col("j.MetaData.time_utc").alias("time_utc_raw"),
        F.coalesce(_pos_field("Latitude"), F.col("j.MetaData.latitude")).alias("lat_raw"),
        F.coalesce(_pos_field("Longitude"), F.col("j.MetaData.longitude")).alias("lon_raw"),
        _pos_field("Sog").alias("sog_raw"),
        _pos_field("Cog").alias("cog_raw"),
        _pos_field("TrueHeading").alias("hdg_raw"),
        F.col("j.Message.PositionReport.NavigationalStatus").alias("nav_status_raw"),
        F.col("j.Message.PositionReport.RateOfTurn").alias("rot_raw"),
    )


def parse_statics(bronze: DataFrame) -> DataFrame:
    """One row per static message carrying a ship type (+ identity fields for the vault).
    StaticDataReport part A only carries the name → kept for the vault with ship_type NULL."""
    env = parse_envelope(bronze).filter(F.col("parse_ok") & F.col("msg_type").isin(*STATIC_TYPES))
    s, r, e = "j.Message.ShipStaticData", "j.Message.StaticDataReport", "j.Message.ExtendedClassBPositionReport"
    dim = lambda p: F.coalesce(F.col(f"{s}.Dimension.{p}"), F.col(f"{r}.ReportB.Dimension.{p}"),  # noqa: E731
                               F.col(f"{e}.Dimension.{p}"))
    length = dim("A") + dim("B")
    beam = dim("C") + dim("D")
    blank = lambda c: F.nullif(F.trim(c), F.lit(""))  # noqa: E731
    return env.select(
        *_keep(env), "msg_type",
        F.coalesce(F.col(f"{s}.UserID"), F.col(f"{r}.UserID"), F.col(f"{e}.UserID"),
                   F.col("j.MetaData.MMSI")).cast("string").alias("mmsi"),
        F.col("j.MetaData.time_utc").alias("time_utc_raw"),
        F.when(F.col(f"{s}.ImoNumber") > 0, F.col(f"{s}.ImoNumber")).alias("imo"),
        blank(F.coalesce(F.col(f"{s}.Name"), F.col(f"{r}.ReportA.Name"), F.col(f"{e}.Name"))).alias("name"),
        blank(F.coalesce(F.col(f"{s}.CallSign"), F.col(f"{r}.ReportB.CallSign"))).alias("callsign"),
        F.nullif(F.coalesce(F.col(f"{s}.Type"), F.col(f"{r}.ReportB.ShipType"), F.col(f"{e}.Type")),
                 F.lit(0)).alias("ship_type"),
        F.when(length > 0, length).cast("double").alias("length_m"),
        F.when(beam > 0, beam).cast("double").alias("beam_m"),
        F.when(F.col(f"{s}.MaximumStaticDraught") > 0, F.col(f"{s}.MaximumStaticDraught")).alias("draught_m"),
        blank(F.col(f"{s}.Destination")).alias("destination"),
        F.when(F.col(f"{s}.Eta.Month").between(1, 12),
               F.format_string("%02d-%02d %02d:%02d", F.col(f"{s}.Eta.Month"), F.col(f"{s}.Eta.Day"),
                               F.col(f"{s}.Eta.Hour"), F.col(f"{s}.Eta.Minute"))).alias("declared_eta"),
    )


def parse_dma_positions(bronze_dk: DataFrame) -> DataFrame:
    """DMA CSV rows (all strings) → the same intermediate contract. Base stations, AtoN, SAR are not vessels."""
    num = lambda c: F.expr(f"try_cast({c} as double)")  # noqa: E731 — ANSI-safe
    ts = F.expr("try_to_timestamp(timestamp, 'dd/MM/yyyy HH:mm:ss')")
    return (bronze_dk.filter(F.col("type_of_mobile").isin("Class A", "Class B"))
            .select(
                F.lit(None).cast("string").alias("kafka_topic"), F.lit(None).cast("int").alias("kafka_partition"),
                F.lit(None).cast("bigint").alias("kafka_offset"), "source_file", "ingest_ts", "source",
                F.to_json(F.struct("timestamp", "mmsi", "latitude", "longitude", "sog", "cog", "heading",
                                   "navigational_status")).alias("payload"),
                "mmsi_token",
                F.lit(True).alias("parse_ok"),
                F.concat(F.lit("DMA "), F.col("type_of_mobile")).alias("msg_type"),
                F.col("mmsi"),
                F.date_format(ts, "yyyy-MM-dd HH:mm:ss").alias("time_utc_raw"),
                num("latitude").alias("lat_raw"), num("longitude").alias("lon_raw"),
                num("sog").alias("sog_raw"), num("cog").alias("cog_raw"),
                F.expr("try_cast(heading as int)").alias("hdg_raw"),
                F.lit(None).cast("int").alias("nav_status_raw"),  # textual in DMA ('Under way using engine')
                F.expr("try_cast(rot as double)").cast("int").alias("rot_raw"),
            ))
