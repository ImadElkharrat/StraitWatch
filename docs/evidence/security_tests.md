# Tests d'accès (T9.2)

Exécutés le 2026-11-21 11:46 UTC par `tools/security_tests.py` : **43/43 PASS**. Chaque test se connecte AVEC le rôle et tente l'action.

| Résultat | Outil | Rôle | Action | Attendu | Obtenu | Détail |
|---|---|---|---|---|---|---|
| PASS | postgres | analyst | SELECT count(*) FROM rt.vessel_last_position | ALLOW | ALLOW | 402 |
| PASS | postgres | analyst | SELECT count(*) FROM vault.vessel_identity | DENY | DENY | ERROR:  permission denied for schema vault |
| PASS | postgres | analyst | DELETE FROM rt.kpi_minute WHERE false | DENY | DENY | ERROR:  permission denied for table kpi_minute |
| PASS | postgres | data_engineer | SELECT count(*) FROM ops.alerts | ALLOW | ALLOW | 15 |
| PASS | postgres | data_engineer | SELECT count(*) FROM vault.vessel_identity | DENY | DENY | ERROR:  permission denied for schema vault |
| PASS | postgres | dpo_auditor | SELECT count(*) FROM vault.vessel_identity | ALLOW | ALLOW | 271 |
| PASS | postgres | dpo_auditor | SELECT count(*) FROM ops.erasure_audit | ALLOW | ALLOW | 0 |
| PASS | postgres | dpo_auditor | DELETE FROM vault.vessel_identity WHERE false | DENY | DENY | ERROR:  permission denied for table vessel_identity |
| PASS | postgres | svc_grafana_ro | SELECT count(*) FROM vault.vessel_identity | DENY | DENY | ERROR:  permission denied for schema vault |
| PASS | postgres | svc_grafana_ro | INSERT INTO ops.alerts(source,severity,message) VALUES ('t','t | DENY | DENY | ERROR:  permission denied for table alerts |
| PASS | superset | viewer | dashboards visibles | sw-executive | sw-executive |  |
| PASS | superset | viewer | données d'un graphique du tableau exécutif | ALLOW | ALLOW | 1 rows |
| PASS | superset | viewer | données d'un graphique Anomalies | DENY | DENY | HTTP 403 |
| PASS | superset | viewer | SQL Lab : SELECT gold.cube_traffic | DENY | DENY | HTTP 403 {"message":"Forbidden"}
 |
| PASS | superset | analyst | dashboards visibles | sw-anomalies,sw-executive,sw-ml,sw-quality | sw-anomalies,sw-executive,sw-ml,sw-quality |  |
| PASS | superset | analyst | SQL Lab : gold.cube_traffic | ALLOW | ALLOW | 1 rows |
| PASS | superset | analyst | SQL Lab : silver.ais_position | ALLOW | ALLOW | 1 rows |
| PASS | superset | analyst | SQL Lab : silver.ais_quarantine | DENY | DENY | HTTP 500 {"errors":[{"error_type":"TABLE_SECURITY_ACCESS_ERROR","extra":{"link":"","tables":["default.silver.ais_quaran |
| PASS | superset | analyst | SQL Lab : bronze.ais_raw | DENY | DENY | HTTP 500 {"errors":[{"error_type":"TABLE_SECURITY_ACCESS_ERROR","extra":{"link":"","tables":["default.bronze.ais_raw"]} |
| PASS | superset | dpo_auditor | données d'un graphique Qualité | ALLOW | ALLOW | 1 rows |
| PASS | superset | dpo_auditor | dashboards visibles | sw-quality | sw-quality |  |
| PASS | superset | dpo_auditor | SQL Lab : SELECT gold.cube_traffic | DENY | DENY | HTTP 403 {"message":"Forbidden"}
 |
| PASS | superset | data_engineer | SQL Lab : SELECT bronze.ais_raw | ALLOW | ALLOW | 1 rows |
| PASS | grafana | viewer | tableaux de bord visibles | sw-live-ops | sw-live-ops |  |
| PASS | grafana | viewer | ouvrir Santé de la plateforme | DENY | DENY |  |
| PASS | grafana | viewer | créer un tableau de bord (dossier Live) | DENY | DENY | HTTP 403 |
| PASS | grafana | viewer | créer une source de données | DENY | DENY | HTTP 403 |
| PASS | grafana | analyst | créer un tableau dans Analyst workspace | ALLOW | ALLOW | created then deleted |
| PASS | grafana | analyst | créer un tableau dans le dossier Live | DENY | DENY | HTTP 403 |
| PASS | grafana | analyst | ouvrir Santé de la plateforme | DENY | DENY |  |
| PASS | grafana | dpo_auditor | ouvrir Santé de la plateforme | ALLOW | ALLOW |  |
| PASS | grafana | dpo_auditor | créer un tableau (dossier Plateforme) | DENY | DENY | HTTP 403 |
| PASS | grafana | data_engineer | ouvrir Santé de la plateforme | ALLOW | ALLOW |  |
| PASS | airflow | analyst | lire les DAG (GET /api/v2/dags) | ALLOW | ALLOW |  |
| PASS | airflow | analyst | déclencher le DAG de gouvernance | DENY | DENY | HTTP 403 |
| PASS | airflow | analyst | créer une variable | DENY | DENY | HTTP 403 |
| PASS | airflow | dpo_auditor | lire les DAG (GET /api/v2/dags) | ALLOW | ALLOW |  |
| PASS | airflow | dpo_auditor | déclencher le DAG de gouvernance | DENY | DENY | HTTP 403 |
| PASS | airflow | dpo_auditor | créer une variable | DENY | DENY | HTTP 403 |
| PASS | airflow | data_engineer | lire les DAG (GET /api/v2/dags) | ALLOW | ALLOW |  |
| PASS | airflow | data_engineer | déclencher le DAG de gouvernance | ALLOW | ALLOW | HTTP 200 |
| PASS | airflow | data_engineer | créer une variable | ALLOW | ALLOW | HTTP 201 |
| PASS | airflow | viewer | se connecter à Airflow | DENY | DENY | HTTP 401 |
