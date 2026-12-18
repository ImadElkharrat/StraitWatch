-- T5.4 — Lambda serving view (plan B5): batch rows below the watermark, speed rows from the watermark on.
-- Path-based tables here; registered as gold.v_traffic_unified in the catalogue in WP8 (Thrift Server).
WITH wm AS (SELECT coalesce(max(watermark_ts), TIMESTAMP '1970-01-01 00:00:00') AS t
            FROM delta.`{root}/gold/batch_state` WHERE layer = 'batch')
SELECT 'batch' AS source, b.hour_ts, b.zone_id, b.ship_type_group, b.msgs, b.vessels, b.avg_sog_kn,
       b.transits_eb, b.transits_wb
FROM delta.`{root}/gold/traffic_hourly_batch` b CROSS JOIN wm WHERE b.hour_ts < wm.t
UNION ALL
SELECT 'speed' AS source, r.hour_ts, r.zone_id, r.ship_type_group, r.msgs, r.vessels_approx AS vessels, r.avg_sog_kn,
       CAST(NULL AS BIGINT) AS transits_eb, CAST(NULL AS BIGINT) AS transits_wb
FROM delta.`{root}/gold/traffic_hourly_rt` r CROSS JOIN wm WHERE r.hour_ts >= wm.t
