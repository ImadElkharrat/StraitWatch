# ADR-003 — Versions épinglées (vérifiées le 18/11/2026)

- Statut : accepté

| Composant | Plan (§6.1) | Retenu | Raison |
|---|---|---|---|
| Spark | 4.1.3 | **4.1.4** (`apache/spark:4.1.4-scala2.13-java21-python3-ubuntu`) | Patch suivant de la même ligne ; 4.1.3 n'existe plus qu'en variante `-r-` (avec R, plus lourde) |
| Delta Lake | 4.3.1 | **4.3.1** (`io.delta:delta-spark_4.1_2.13:4.3.1`, pip `delta-spark==4.3.1 --no-deps`) | Artefact vérifié sur Maven Central |
| Kafka connector / JDBC | — | `spark-sql-kafka-0-10_2.13:4.1.4`, `postgresql:42.7.8` | Jars copiés dans `/opt/spark/jars` au build |
| Kafka | 4.3.x | **4.3.2** (`apache/kafka`), KRaft | Dernier patch 4.3 |
| Debezium Connect | 3.7.x | **3.7.1.Final** (`quay.io/debezium/connect`) — Kafka Connect 4.3.1 | Tag vérifié sur quay.io ; plugin `PostgresConnector` présent |
| PostgreSQL | 16 | **16.15** | Tag exact |
| Python (image Spark) | 3.11–3.12 | 3.10 (Ubuntu 22.04 de l'image officielle) | Imposé par l'image officielle ; compatible pyspark/delta/GX/MLflow |
| busybox | 1.36 | 1.36.1 | init du volume |

Jars : résolus par Ivy au **build** puis copiés dans `$SPARK_HOME/jars` → aucun téléchargement à l'exécution
(vérifié : `make spark-smoke-offline` et `make test` tournent avec `--network none`).
GX et MLflow seront ajoutés à l'image en WP4 / WP6.
