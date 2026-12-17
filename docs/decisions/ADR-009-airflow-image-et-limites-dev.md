# ADR-009 — Image Airflow et exécution des DAG sur la machine de dev

- Date : 20/11/2026
- Statut : accepté

## Contexte
- Airflow 3.3 exige Python ≥ 3.11 ; l'image officielle Spark 4.1.4 (Ubuntu 22.04) est en Python 3.10.
- La machine de dev (7,7 Go, VM Docker ~3,7 Go, projet sur disque USB) ne supporte pas Airflow + MLflow + un driver Spark de 1 Go
  en même temps (VM Docker tombée, `exit 135`, pendant le DAG ML).

## Décision
1. Image `straitwatch/airflow` = `apache/airflow:3.3.2-python3.12` + Java 17 + **`/opt/spark` copié de `straitwatch/spark`**
   (même Spark, mêmes jars, aucun téléchargement à l'exécution) ; couche pip avant la copie Spark (reconstruction rapide).
2. Airflow tourne en **uid 185:0** pour écrire le lakehouse comme les jobs Spark.
3. Dev : `airflow standalone`, Spark `local[2]`, `AIRFLOW_USE_JOB_SCHEDULE=False` (runs manuels seulement), délais d'import
   relevés, `STRAITWATCH_REQUIRE_STREAMING=false` (heartbeat/Kafka en avertissement).
   Machine de test : services Airflow séparés, `spark://spark-master:7077`, planning horaire actif, streaming requis.
4. Le DAG ML (T7.3) est validé **sur la machine de test** ; ses jobs ont été validés un par un en WP6.

## Conséquences
`.env` porte toutes ces différences (une seule ligne à changer par réglage) ; le rapport présente T7.3 comme « implémenté,
jobs validés, orchestration à confirmer sur la machine de test » (ADR-006).
