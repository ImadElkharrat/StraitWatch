"""T4.4 — Great Expectations suites (GX Core 1.x). Blocking suite = the quarantine contract of Silver positions.

Each blocking expectation maps to the same reason name as transforms.clean_ais.blocking_rules(), so rule-based
(Spark) and GX-based decisions are comparable; tests/unit/test_quality.py keeps them in sync.
"""
from __future__ import annotations

import great_expectations.expectations as gxe

from straitwatch.transforms.clean_ais import MMSI_RE

GX_COLUMNS = ["msg_id", "mmsi", "event_ts", "lat", "lon", "sog_kn", "cog_deg", "heading_deg"]

# (expectation, reason) — reason names identical to blocking_rules() keys
BLOCKING = [
    (gxe.ExpectColumnValuesToNotBeNull(column="msg_id"), "missing_msg_id"),
    (gxe.ExpectColumnValuesToBeUnique(column="msg_id"), "duplicate_msg_id"),
    (gxe.ExpectColumnValuesToNotBeNull(column="mmsi"), "invalid_mmsi"),
    (gxe.ExpectColumnValuesToMatchRegex(column="mmsi", regex=MMSI_RE), "invalid_mmsi"),
    (gxe.ExpectColumnValuesToNotBeNull(column="event_ts"), "missing_event_ts"),
    (gxe.ExpectColumnValuesToNotBeNull(column="lat"), "missing_position"),
    (gxe.ExpectColumnValuesToNotBeNull(column="lon"), "missing_position"),
    (gxe.ExpectColumnValuesToBeBetween(column="lat", min_value=-90, max_value=90), "lat_out_of_range"),
    (gxe.ExpectColumnValuesToBeBetween(column="lon", min_value=-180, max_value=180), "lon_out_of_range"),
]

# warning suite: reported in dq_results, never quarantines
WARNING = [
    gxe.ExpectColumnValuesToNotBeNull(column="sog_kn", mostly=0.90),
    gxe.ExpectColumnValuesToNotBeNull(column="cog_deg", mostly=0.80),
    gxe.ExpectColumnValuesToNotBeNull(column="heading_deg", mostly=0.40),
    gxe.ExpectColumnValuesToBeBetween(column="sog_kn", min_value=0, max_value=60, mostly=0.999),
]


def reason_of(expectation_config, blocking=None) -> str | None:
    """Expectation result config → reason name (by type + column)."""
    t, col = expectation_config.type, expectation_config.kwargs.get("column")
    for e, reason in blocking or BLOCKING:
        if e.expectation_type == t and e.column == col and (
                t != "expect_column_values_to_be_unique" or reason == "duplicate_msg_id"):
            return reason
    return None

# Silver-window suite (T7.2 DAG gate): Silver stores no raw MMSI (pseudonymisation) → the token replaces the MMSI checks
SILVER_WINDOW_COLUMNS = ["msg_id", "vessel_token", "event_ts", "lat", "lon", "sog_kn", "cog_deg", "heading_deg"]
BLOCKING_SILVER = [
    (gxe.ExpectColumnValuesToNotBeNull(column="msg_id"), "missing_msg_id"),
    (gxe.ExpectColumnValuesToBeUnique(column="msg_id"), "duplicate_msg_id"),
    (gxe.ExpectColumnValuesToNotBeNull(column="vessel_token"), "missing_vessel_token"),
    (gxe.ExpectColumnValueLengthsToEqual(column="vessel_token", value=16), "bad_vessel_token"),
    (gxe.ExpectColumnValuesToNotBeNull(column="event_ts"), "missing_event_ts"),
    (gxe.ExpectColumnValuesToNotBeNull(column="lat"), "missing_position"),
    (gxe.ExpectColumnValuesToNotBeNull(column="lon"), "missing_position"),
    (gxe.ExpectColumnValuesToBeBetween(column="lat", min_value=-90, max_value=90), "lat_out_of_range"),
    (gxe.ExpectColumnValuesToBeBetween(column="lon", min_value=-180, max_value=180), "lon_out_of_range"),
]
