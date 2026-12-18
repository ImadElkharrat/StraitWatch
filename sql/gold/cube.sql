-- T5.3 — Traffic cube (plan B5). Executed by batch/cube.py with temp views:
--   pos (silver.ais_position), tr (gold.transits), an (gold.anomaly_events), vattr (vessel → type, flag, zone)
-- One stacked row set: each row carries exactly one measure (message, transit or anomaly), so all three can be
-- aggregated by the same GROUPING SETS. gid = grouping_id(day, hour_of_day, zone_id, ship_type_group, flag_mid).
WITH rows AS (
  SELECT to_date(event_ts) AS day, hour(event_ts) AS hour_of_day, zone_id, ship_type_group, flag_mid,
         vessel_token, sog_kn, 1 AS is_msg, 0 AS is_transit, 0 AS is_anomaly
  FROM pos
  UNION ALL
  SELECT to_date(tr.cross_ts), hour(tr.cross_ts), tr.zone_id, tr.ship_type_group, v.flag_mid,
         tr.vessel_token, CAST(NULL AS DOUBLE), 0, 1, 0
  FROM tr LEFT JOIN vattr v ON tr.vessel_token = v.vessel_token
  UNION ALL
  SELECT to_date(an.event_ts), hour(an.event_ts), coalesce(v.zone_id, 'OTHER'), coalesce(v.ship_type_group, 'UNKNOWN'),
         v.flag_mid, an.vessel_token, CAST(NULL AS DOUBLE), 0, 0, 1
  FROM an LEFT JOIN vattr v ON an.vessel_token = v.vessel_token
)
SELECT day, hour_of_day, zone_id, ship_type_group, flag_mid,
       sum(is_msg) AS msgs,
       count(DISTINCT CASE WHEN is_msg = 1 THEN vessel_token END) AS vessels,
       avg(sog_kn) AS avg_sog_kn,
       sum(is_transit) AS transits,
       sum(is_anomaly) AS anomalies,
       grouping_id(day, hour_of_day, zone_id, ship_type_group, flag_mid) AS gid
FROM rows
GROUP BY GROUPING SETS (
  (day, hour_of_day, zone_id, ship_type_group),   -- drill-down: hour × zone × type
  (day, zone_id, ship_type_group),
  (hour_of_day, zone_id, ship_type_group),         -- daily profile
  (day, flag_mid),                                 -- flags per day
  (day),
  ()                                               -- grand total (gid = 31)
)
