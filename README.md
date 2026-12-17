# StraitWatch

Plateforme décisionnelle Lambda (Delta Lake, Spark, Airflow, MLflow, Superset, Grafana) pour le trafic maritime du détroit de Gibraltar et de Tanger Med.

**Statut de validation du sujet : VALIDÉ (18/11/2026)** (voir `docs/validation/`)

Plan détaillé : `Implementation_Plan (1).md`.

## Démarrer avec les données de rejeu

Depuis la racine du dépôt, dans Bash avec Docker Compose, GNU Make et Python 3.10 ou plus récent. Les commandes NiFi ci-dessous initialisent un **nouveau** déploiement. Sur un flux existant, `deploy` remplace le groupe de processus StraitWatch.

```bash
test -f .env || cp .env.example .env
python -m pip install -e '.[dev]'
python -m pip install requests
python tools/make_secrets.py
python tools/rbac_setup.py --only airflow
docker compose --profile core --profile serve --profile orch build spark-master superset airflow
make test
docker compose --profile core up -d --wait
make db-roles
bash infra/connect/register.sh
python tools/nifi_deploy.py deploy --replay-dir /data/sample --replay-filter 'spike_.*' --replay-speed 10 --start ais_replay
```

Pour alimenter Grafana, ajouter `gold_rt_minute,gold_rt_hourly,last_position` à `STREAMING_QUERIES` dans `.env`, puis démarrer les services.

```bash
docker compose --profile core --profile stream --profile orch up -d spark-streaming grafana mlflow airflow
```

Le rejeu conserve les dates AIS de novembre 2026. Pour les graphiques historiques, sélectionner le **18 novembre 2026**. Le démarrage des conteneurs ne crée pas à lui seul les sorties batch et ML. Les jobs Gold et les fenêtres de traitement sont décrits dans [Gold et Lambda](docs/gold_lambda.md). Le modèle danois nécessite l’archive décrite dans [Bronze](docs/lakehouse_bronze.md). Une fois les tables matérialisées, `make up-serve` enregistre le catalogue et démarre Superset. Les résultats de la revue figurent dans [le bilan des vérifications](docs/results.md).

## Avancement
| WP | Statut |
|---|---|
| WP0 Validation et kickoff | ✅ terminé (18/11) — spike NO-GO volume → ADR-002, enregistreur actif |
| WP1 Fondations plateforme | ✅ terminé (18/11) — core healthy en 114 s, Spark+Delta hors réseau, 13 tests verts |
| WP2 Ingestion | ✅ terminé (18/11) — NiFi live/rejeu/météo, Debezium CDC sans perte, simulateur, injecteur (docs/ingestion.md) |
| WP3 Bronze | ✅ terminé (18/11) — Kafka→Bronze sans perte (kill test), CDC, référentiels, 15,6 M lignes DMA, maintenance (docs/lakehouse_bronze.md) |
| WP4 Silver + qualité | ✅ terminé (18/11) — parse/clean partagés, GX + quarantaine, parité stream = batch, CDC, SCD2 + coffre ; DMA complet et latence ≤ 30 s à confirmer sur la machine de test (docs/silver_quality.md, ADR-006) |
| WP5 Gold + Lambda | ✅ terminé (18/11) — vitesse + batch + cube + réconciliation (expérience retard OK→WARN→OK), anomalies ; cadence continue à mesurer sur la machine de test (docs/gold_lambda.md, ADR-007) |
| WP6 Machine Learning | ✅ P0 terminé (19/11) — EDA + porte Skagen, features, GBT MAE 6,1 min = 0,55 × ligne de base, MLflow champion/challenger (docs/results.md, ADR-008) ; P1 T6.5–T6.7 à décider |
| WP7 Orchestration + MLOps | ✅ (20/11) — MLflow server PG, Airflow 3.3.2, DAG principal 10/10 vert + idempotent + blocage DQ prouvé, gouvernance dry-run ; DAG ML à exécuter sur la machine de test (docs/orchestration.md, ADR-009) |
| WP8 Restitution | ✅ (21/11) — Spark Thrift Server (SASL, 30 tables Delta + vues), Superset 6.1.0 : 4 tableaux de bord / 34 graphiques en code, réimportés sur pile vierge ; Grafana 13.0.2 : 2 tableaux de bord + 4 alertes, compte lecture seule (docs/restitution.md) |
| WP9 Gouvernance + sécurité + RGPD | ✅ (21/11) — catalogue en code (ADR-010 : dictionnaire, lineage contrôlé, étiquettes PII sur les tables) ; matrice d'accès PostgreSQL/Superset/Grafana/Airflow, 43/43 tests d'accès ; effacement par CDC réel sur 2 navires (0 ligne partout, DELETE dans l'historique, fichiers supprimés, DONE) ; ROPA, DPIA, runbooks (docs/governance/) |
