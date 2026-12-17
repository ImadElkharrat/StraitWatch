# Restitution (WP8) : Superset (décider) et Grafana (surveiller)

Vérifié les 20 et 21/11/2026 sur la machine de dev.

Code et configuration :
- Docker : services `spark-thrift`, `superset` (profil `serve`) et `grafana` (profil `stream`) dans `docker-compose.yml`.
- Superset : `infra/superset/` (Dockerfile, `superset_config.py`, `init.sh`, `assets/`).
- Grafana : `infra/grafana/` (provisioning, dashboards).
- PostgreSQL : `infra/postgres/roles.sql`.
- Catalogue : `sql/ddl/` (généré).
- Outils : `tools/gen_ddl.py`, `tools/register_catalog.sh`, `tools/superset_assets.py`, `tools/grafana_dashboards.py`.
- Tests : `tests/unit/test_restitution.py`.

Tout est **décrit dans le dépôt** : rien n'est cliqué à la main. Une pile vierge recrée les mêmes tableaux de bord.

## Architecture

```
lakehouse Delta (volume) ──► Spark Thrift Server :10000 (SASL, réseau bi) ──► Superset :8088  (4 tableaux de bord métier)
serving PostgreSQL (rt, ops) ──► svc_grafana_ro (lecture seule) ──────────────► Grafana :3000   (2 tableaux de bord + 4 alertes)
```

Ni Superset ni Grafana n'ont de route vers Kafka ni vers `pg-ops`. Tous deux sont uniquement sur le réseau `bi` (T1.6).
Test : depuis le conteneur `superset`, `kafka` et `pg-ops` ne se résolvent même pas (`gaierror`).

## T8.1 — Spark Thrift Server et connexion Superset

| Élément | Mise en œuvre |
|---|---|
| Serveur | `HiveThriftServer2` lancé au premier plan avec `spark-submit` (image `straitwatch/spark:0.3.1`, `local[2]` en dev). Le fournisseur `CUSTOM` vérifie les comptes Thrift via SASL. |
| Catalogue | Metastore **Derby embarqué** dans `/lakehouse/_metastore` (volume persistant), entrepôt dans `/lakehouse/_warehouse`. Il **survit à un redémarrage complet de Docker** (vérifié le 21/11). |
| Enregistrement | `tools/gen_ddl.py` génère `sql/ddl/10_bronze.sql`, `20_silver.sql`, `30_gold.sql` et `40_views.sql` à partir de `tables.py` (source unique). Chaque table y est créée par `CREATE TABLE IF NOT EXISTS … USING DELTA LOCATION …`, avec sa description. `tools/register_catalog.sh` les exécute avec beeline et **ignore** les tables pas encore créées sur la machine. |
| Résultat | **30 tables + la vue `gold.v_traffic_unified`**. Les tables sont lues **en Delta** : `DESCRIBE DETAIL` indique `format = delta`, et les comptages sont identiques par le catalogue et par chemin (`delta.\`/lakehouse/…\``). |
| Vue Lambda | `gold.v_traffic_unified` renvoie le batch avant le watermark de `gold.batch_state` et la couche vitesse après. Mesuré : batch de 10:00 à 20:00 (195 lignes), vitesse à 21:00 (26 lignes). |
| Image Superset | `straitwatch/superset:0.1.0`, qui part de `apache/superset:6.1.0` et ajoute `pyhive[hive_pure_sasl]==0.7.0`, `thrift==0.20.0`, `thrift-sasl==0.4.3` et `psycopg2-binary==2.9.10`. |
| Connexion | `hive://svc_superset@spark-thrift:10000/default` avec `engine_params.connect_args.auth = CUSTOM`. Le démarrage injecte le mot de passe du compte de service à partir du secret Docker. La connexion est en **lecture seule** (`allow_dml: false`) et exposée dans SQL Lab. |
| Jeux de données | Les 6 exigés (`v_traffic_unified`, `cube_traffic`, `anomaly_events`, `ml_eval`, `dq_results`, `reconciliation_audit`), plus `congestion_hourly`, `eta_predictions` et `transits`. Deux jeux virtuels s'y ajoutent : `ml_eval_latest` (dernière évaluation de chaque modèle) et `quarantine_by_reason` (`explode` des motifs de quarantaine Silver). |
| Métadonnées Superset | Base `superset` dans `pg-meta`, qui appartient au compte de service `svc_superset`. `SECRET_KEY`, le mot de passe admin et le mot de passe de la base sont des **secrets Docker**. |

Note : Superset refuse les sous-requêtes dans les filtres SQL ad hoc (`ADHOC_SUBQUERY_NOT_ALLOWED`). C'est une bonne
protection, qu'on conserve. La logique « dernière évaluation » est donc portée par le jeu virtuel `ml_eval_latest`.

## T8.2 — Les quatre tableaux de bord Superset (34 graphiques)

| # | Tableau de bord (slug) | Contenu | Filtres |
|---|---|---|---|
| 1 | **Trafic, vue direction** (`sw-executive`) | Messages, transits à G1, indice de congestion (avec tendance), messages par heure **batch vs vitesse** (Lambda), messages par zone, transits EB/WB par heure, **cube** : carte de chaleur heure du jour × type de navire (`gid = 17`), tableau croisé jour × zone × type (`gid = 9`) | zone, type de navire |
| 2 | **Anomalies et risque** (`sw-anomalies`) | Nombre d'anomalies et de navires concernés, répartition par type et par sévérité, anomalies par heure et par type, top 10 des navires (pseudonymisés), journal des anomalies | type, sévérité |
| 3 | **Performance du modèle ETA** (`sw-ml`) | MAE du GBT comparée à la baseline, part des ETA à ± 5 min, n évalués, MAE et ± 5 min **par tranche de distance**, MAE par type de navire, tableau d'évaluation, échantillon d'ETA prédites vs naïves | — |
| 4 | **Qualité des données et gouvernance** (`sw-quality`) | Succès GX moyen, lots bloqués, lignes en quarantaine, réconciliations en FAIL, % de succès par lot, quarantaine par motif, écart relatif vitesse vs batch par heure, statut des réconciliations, audit de réconciliation, résultats des contrôles | — |

Cycle de vie, entièrement décrit dans le code :
1. `tools/superset_assets.py` (ou `make superset-assets`) supprime les anciens objets StraitWatch, puis crée la
   connexion, les jeux de données, les graphiques et les tableaux de bord par l'API REST.
2. Il **appelle ensuite le point d'accès aux données de chaque graphique** : chacun doit renvoyer au moins une ligne.
3. Il exporte le tout dans `infra/superset/assets/straitwatch_dashboards.zip` (49 fichiers YAML ; vérifié : aucun
   secret dedans).
4. Au démarrage, `infra/superset/init.sh` exécute `db upgrade`, crée l'admin, lance `init` puis
   **`import-dashboards`**. Les identifiants sont déterministes, ce qui rend l'export reproductible.

### Couverture des KPI du §1.4

| KPI | Où |
|---|---|
| Navires actifs (10 min) | Grafana *Opérations en direct* |
| Débit de messages et taux valide | Grafana (messages/minute) ; Superset 4 (succès GX par lot) |
| Transits horaires EB/WB | Superset 1 |
| Indice de congestion | Superset 1 |
| ETA à la porte | Superset 3 (prédictions) |
| Erreur ETA par tranche de distance et type | Superset 3 |
| Événements d'anomalie | Superset 2 ; Grafana (flux) |
| Delta de réconciliation | Superset 4 ; Grafana *Santé de la plateforme* |
| Taux de réussite DQ et quarantaine par motif | Superset 4 ; Grafana |
| Latence du pipeline p50/p95 | **non mesurable en rejeu.** L'heure de traitement d'un rejeu tombe des jours après l'heure d'événement. À mesurer en direct (aisstream) sur la machine de test ; T8.4 (Prometheus) est en P1. |
| Écart ETA déclarée vs prédite (P1) | non fait (P1) |

## T8.3 — Grafana (supervision temps réel)

| Élément | Mise en œuvre |
|---|---|
| Image | `grafana/grafana-oss:13.0.2`. Mot de passe admin fourni par secret (`GF_SECURITY_ADMIN_PASSWORD__FILE`), inscription et accès anonyme désactivés. |
| Source de données | `infra/grafana/provisioning/datasources/serving.yaml` : PostgreSQL `serving` avec le compte **`svc_grafana_ro`**, mot de passe lu par `$__file{}`. |
| Droits | `roles.sql` : `SELECT` sur `rt` et `ops` uniquement, **aucun accès à `vault`**, plus `REVOKE CONNECT … FROM PUBLIC` sur `serving`. Tests : lecture de `rt` OK (402 lignes) ; `vault` → *permission denied* ; `DELETE` → *permission denied*. |
| Tableaux de bord | Générés par `tools/grafana_dashboards.py`. **Opérations en direct** (7 panneaux : navires actifs, messages par minute, anomalies ouvertes, dernière donnée, **carte géographique**, flux d'anomalies, messages par zone). **Santé de la plateforme** (8 panneaux : âge du heartbeat, succès DQ, réconciliation, alertes, séries temporelles, tables d'audit). Les 15 panneaux renvoient des données. |
| Alertes | `provisioning/alerting/rules.yaml` contient 4 règles : heartbeat périmé (> 2 min), aucun message depuis 2 min, réconciliation en FAIL, alerte critique du pipeline. Constaté streaming arrêté : les deux premières se déclenchent, les deux autres restent inactives. C'est le comportement attendu. |

Les mesures « en direct » utilisent l'**horloge des événements**, comme dans le reste du projet, pour qu'un rejeu se
comporte comme le flux réel.

## Exploitation

```bash
make db-roles            # comptes svc_grafana_ro / svc_superset et base superset (idempotent)
make build-superset      # image straitwatch/superset:0.1.0
make up-serve            # Thrift, enregistrement du catalogue, Superset (import des 4 tableaux de bord)
make superset-verify     # 4 tableaux de bord, chaque graphique renvoie des lignes
make superset-assets     # après une modification de tools/superset_assets.py : reconstruit et réexporte
```

Accès : Superset sur <http://localhost:8088> (admin, mot de passe dans `secrets/superset_admin_password`) ; Grafana sur
<http://localhost:3000> (admin, `secrets/grafana_admin_password`).

Mémoire en dev : `spark-thrift` ≈ 1,2 Go, `superset` ≈ 1,2 Go (2 workers gunicorn, pas de Redis : cache
`SimpleCache`). Sur la machine de test : `THRIFT_MASTER=spark://spark-master:7077`.

## Vérifications

| Critère du plan | Résultat |
|---|---|
| T8.1 : SQL Lab renvoie des lignes du cube ; les aperçus des jeux de données fonctionnent | ✅ `gold.cube_traffic` renvoie 536 lignes via Thrift ; les 11 jeux de données répondent, dont les 2 virtuels |
| T8.2 : une pile vierge recrée les 4 tableaux de bord | ✅ base `superset` supprimée et recréée vide, puis redémarrage : `[straitwatch] assets imported`, 4 tableaux de bord et 34/34 graphiques avec des données |
| T8.2 : chaque KPI du §1.4 apparaît quelque part | ✅ sauf la latence p50/p95 (non mesurable en rejeu, voir ci-dessus) et le KPI P1 |
| T8.3 : 2 tableaux de bord et des alertes provisionnés en code | ✅ 2 tableaux de bord (15 panneaux), 4 règles évaluées |
| T1.6 : le réseau BI n'atteint pas Kafka | ✅ `kafka:9092` non résolu depuis `superset` |
| Robustesse | ✅ après un redémarrage complet de Docker, le catalogue Thrift persiste et 34/34 graphiques fonctionnent |

Reste pour WP9 (T9.2) : rôles Superset `viewer` / `analyst` (le viewer ne voit que le tableau de bord exécutif, pas
SQL Lab) et équipes Grafana. Le compte `svc_superset_ro` de la matrice n'est pas utile tant que Superset lit le lakehouse
par Thrift et non par la base `serving`.
