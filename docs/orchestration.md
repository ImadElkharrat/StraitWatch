# Orchestration et MLOps (WP7)

Vérifié les 19–20/11/2026 sur la machine de dev. Code : `dags/` (3 DAG + `_common.py`), `infra/airflow/Dockerfile`,
service `mlflow` / `airflow` dans `docker-compose.yml` (profil `orch`), jobs `quality/run_validation.py`,
`batch/retention.py`, heartbeat dans `streaming/silver.py` et `streaming/gold_rt.py`, outils `tools/airflow_run.sh`,
`tools/airflow_wait.sh`, `tools/build_image.sh`. Décision : ADR-009.

## Composants

| Composant | Mise en œuvre |
|---|---|
| **MLflow server** (T7.6) | image `straitwatch/spark` (MLflow 3.17.2), backend **PostgreSQL** (base `mlflow` de `pg-meta`, URI dans le secret `mlflow_db_uri`), artefacts **servis par le serveur** (`--serve-artifacts`, stockage `/lakehouse/mlflow/artifacts`), healthcheck `/health` |
| **Airflow 3.3.2** (T7.1) | image `straitwatch/airflow:0.1.1` : base officielle Python 3.12 + Java 17 + **la distribution Spark 4.1.4 copiée de l'image Spark** (même version que le cluster, jars Delta/Kafka/JDBC inclus) + GX 1.24.1 + MLflow 3.17.2 ; LocalExecutor, base `airflow` de `pg-meta` (secret `airflow_db_conn`) ; tourne en **uid 185** (celui des écrivains Spark) pour écrire le lakehouse. Dev : `airflow standalone`, Spark `local[2]`, pas de runs planifiés automatiques (`AIRFLOW_USE_JOB_SCHEDULE=False`) |
| Connexions | `spark_default` (dev `local[2]`, test `spark://spark-master:7077`), PostgreSQL de restitution via secrets, MLflow via `MLFLOW_TRACKING_URI=http://mlflow:5000` |

## DAG

| DAG | Tâches |
|---|---|
| `straitwatch_pipeline` (horaire, `max_active_runs=1`, `catchup=False`) | `checks` (heartbeat streaming, Kafka) → `silver_batch.compact_silver` → `quality.gx_validate_silver_window` → **`quality.dq_gate`** (short-circuit) → `gold_batch.build_hourly` → `reconcile.reconcile_speed_vs_batch` → `reconcile.build_cube` → `serve` (WP8) → `governance` (WP9) ; toute tâche en échec → ligne dans `ops.alerts` |
| `straitwatch_ml_daily` | `build_training_set` → `train_register_promote` (MLflow, alias `challenger`, promotion `champion` si MAE ≤ 0,95 × champion) → `smoke_score_champion` |
| `straitwatch_governance_daily` | `retention` (**dry-run par défaut**) → `process_erasure_requests` (WP9) → `catalog_ingestion` (WP9) |

## Vérifications (critères du plan §8 WP7)

| Tâche | Critère | Mesuré |
|---|---|---|
| T7.1 Airflow | UI joignable ; une tâche `SparkSubmitOperator` s'exécute | ✅ API 3.3.2 OK, 3 DAG chargés sans erreur ; 7 tâches `SparkSubmitOperator` exécutées avec succès |
| T7.2 DAG principal | run complet vert ; relancer un intervalle → sorties identiques ; défaillance bloquante → arrêt + alerte | ✅ run 18/11 20:00 : **10/10 tâches vertes** (GX 312 lignes, cube 5 912 = 5 912) ; relance du même intervalle → **même hash `5ec4913a3700447c`** ; injection de 20 % de coordonnées fausses (via Kafka → Bronze → Silver) → `dq_gate` **BLOCK** (succès 80 %), **5 groupes aval `skipped`**, **alerte critique** dans `ops.alerts` |
| T7.3 DAG ML | un run crée un run MLflow et ne promeut que si meilleur | ⚠ DAG écrit et chargé ; ses 3 jobs sont **ceux validés en WP6** (2 runs, v1 champion / v2 challenger non promue, rechargement du champion) ; **exécution sous Airflow à faire sur la machine de test** : sur le PC de dev, Airflow + MLflow + driver Spark 1 Go ont fait tomber la VM Docker (`exit 135`) |
| T7.4 gouvernance | dry-run liste ce qui serait supprimé ; run réel supprime et journalise | ✅ dry-run : 13 tables Bronze → Gold avec leur politique (0 ligne : données de < 1 jour) ; suppression réelle démontrée en WP9 (rétention réglée en minutes) |
| T7.5 heartbeat | arrêt du streaming → alerte < 3 min | ◐ heartbeat écrit à chaque micro-lot (`ops.pipeline_heartbeat`), check Airflow → alertes `warning` dans `ops.alerts` (« no heartbeat ») ; règle d'alerte continue **Grafana en WP8** |
| T7.6 MLflow | l'UI montre les expériences | ✅ serveur `/health` OK sur PostgreSQL ; registre neuf (les runs WP6 restent dans l'ancienne base SQLite) → premier entraînement via le DAG ML sur la machine de test |

## Défauts trouvés et corrigés pendant WP7
1. Airflow 3.3 exige Python ≥ 3.11 (image Spark : 3.10) → image Airflow séparée, Spark copié depuis l'image Spark.
2. `delta-spark` 4.3.1 déclare `pyspark<=4.1.1` ; Airflow 3.3.2 exige PyYAML > 6.0.2 → `--no-deps` et épinglages retirés.
3. **Jars Jackson en double** dans l'image Spark (copies Ivy) → `NoSuchMethodError` → `infra/spark/prune_jars.sh` (image 0.3.1, 25 jars retirés).
4. Droits sur le lakehouse (uid 50000 vs 185) → Airflow en uid 185:0.
5. **Les runs manuels d'Airflow 3 ont un intervalle vide** → fenêtre = heure de la date logique (`WINDOW` / `window_bounds`).
6. Contrôle du cube : comparer les mêmes heures finalisées.
7. Délai d'import des DAG (30 s) dépassé sur disque USB chargé → 120 s.

## Incidents d'environnement
- Le **disque externe E:** s'est déconnecté 3 fois : suspension sélective USB active et extinction autorisée du disque → désactivées le 20/11 (plus de déconnexion ensuite).
- La VM Docker est tombée plusieurs fois sous charge (`exit 135`) ; les données ont toujours été retrouvées intactes (contrôle `silver_report` après chaque incident, commits Delta atomiques).
