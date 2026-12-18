# Gouvernance, sécurité et RGPD (WP9)

Vérifié le 21/11/2026 sur la machine de dev. Décision structurante : [ADR-010](../decisions/ADR-010-catalogue-en-code.md).
OpenMetadata est remplacé par un catalogue décrit en code, car la VM Docker n'a que 3,9 Gio pour au moins 6 requis.

| Document | Contenu |
|---|---|
| [access_matrix.md](access_matrix.md) | matrice d'accès implémentée et ses limites |
| [ropa.md](ropa.md) | registre des traitements (art. 30) |
| [dpia_lite.md](dpia_lite.md) | analyse d'impact simplifiée, risques résiduels |
| [retention_policy.md](retention_policy.md) | durées de conservation et effacement physique |
| [erasure_runbook.md](erasure_runbook.md) | procédure de demande d'accès et d'effacement |
| [breach_runbook.md](breach_runbook.md) | violation de données (72 h) |
| [lineage.md](lineage.md), [glossary.md](glossary.md), [../data_dictionary.md](../data_dictionary.md) | catalogue généré (`make catalog-docs`) |
| [demo_script.md](demo_script.md) | scènes 6 et 8 (T9.4) |

## T9.1 — Catalogue (repli décrit en code)
- **Source unique** : `common/tables.py`. Chaque table y porte son propriétaire, sa description, son niveau PII et les
  étiquettes de ses colonnes (`column_tags`).
- **`governance/catalog_sync.py`** (tâche `catalog_sync` du DAG de gouvernance) les écrit sur les tables Delta :
  propriétés `straitwatch.*` et commentaires `[PII]` / `[Pseudonymous]`. Vérifié via Thrift : `DESCRIBE bronze.ais_raw`
  montre `payload [PII]`, `kafka_key [PII]`, `mmsi_token [Pseudonymous]` ; Silver ne montre que des jetons.
- **`tools/gen_catalog.py`** génère le dictionnaire (30 tables, colonnes typées et étiquetées), le glossaire (15 termes,
  dont AIS, MMSI, SOG, COG, Gate, Transit, Congestion index) et le lineage. Le lineage comprend 21 jobs dans
  `config/lineage.yaml`, plus les arêtes Superset et Grafana générées. Le script **échoue** si une table Gold n'a pas de
  propriétaire ou de description, si le lineage et le registre divergent, ou si aucun chemin ne relie `ais.raw` à un
  graphique Superset.
- Correction de classification : `bronze.ais_raw` passe de `pseudonymous` à **`personal`** (son payload contient le
  MMSI et le nom en clair).

## T9.2 — Sécurité
- PostgreSQL (`roles.sql`) : rôles `analyst`, `data_engineer`, `dpo_auditor`. Le coffre n'est lisible que par le DPO,
  avec la fonction `vault.subject_token(mmsi)`.
- Superset : `DASHBOARD_RBAC`, rôles `SW_Viewer`, `SW_Analyst` et `SW_DPO`. SQL Lab de l'analyste limité à Gold et à
  Silver pseudonymisé.
- Grafana : équipes, dossiers *Live*, *Plateforme*, *Alertes* et *Analyst workspace* avec leurs propres droits.
- Airflow : `SimpleAuthManager` avec les rôles `viewer` et `admin`.
- **`tools/security_tests.py` : 43/43 PASS** ([preuve](../evidence/security_tests.md)). Chaque test se connecte en tant
  que le rôle concerné. Exemples :
  - le viewer ne voit que le tableau de direction et n'a ni SQL Lab ni compte Airflow ;
  - l'analyste est refusé sur `silver.ais_quarantine`, sur `bronze.ais_raw` et sur le coffre ;
  - le rôle Grafana `svc_grafana_ro` ne peut ni écrire ni lire le coffre ;
  - le viewer Grafana ne peut rien créer ;
  - l'analyste ne peut pas déclencher de DAG.

## T9.3 — Pack RGPD : effacement par CDC
`batch/erasure.py`, tâches `process_erasure_requests` → `verify_erasure` du DAG `straitwatch_governance_daily`.

| Critère du plan | Résultat (demandes n°1 et n°2, deux navires réels) |
|---|---|
| Demande reçue par CDC | INSERT dans `portops.erasure_requests`, puis Debezium, Kafka et Bronze, et enfin `silver.erasure_requests` en `PENDING` |
| Après le run du DAG, comptes par jeton = 0 partout | ✅ `verify_erasure` est vert : 0 ligne dans les 13 tables à jeton, le Bronze CDC, `serving`, le coffre et la source ([erasure_verify.json](../evidence/erasure_verify.json)) ; `gold.v_subject_access` renvoie 0 |
| `DESCRIBE HISTORY` montre les suppressions | ✅ `DELETE` avec `numDeletedRows` identique au dry-run (`bronze.ais_raw` 43, `silver.ais_position` 37, `gold.anomaly_events` 3…), puis `VACUUM START` et `VACUUM END` |
| Fichiers physiquement supprimés après `VACUUM` | ✅ contrôle indépendant à partir des journaux Delta : les 18 fichiers retirés par les `DELETE` (10 tables) **n'existent plus** ([erasure_files_check.json](../evidence/erasure_files_check.json)) |
| Demande marquée terminée, avec horodatage | ✅ `DONE` et `completed_at` dans la source **et dans Silver** (retour par le CDC) |
| Événements CDC tardifs | ✅ les 5 images « before » des suppressions à la source, arrivées après le job, ont été purgées par le **balayage** (`sweep`) |

**Incidents pendant le run, et ce qu'ils ont appris :**
1. Le driver Spark a été tué par manque de mémoire (OOM, code -9) dans le conteneur Airflow à 2,2 Go. La limite passe à
   **2,8 Go** (`AIRFLOW_MEM`).
2. Le disque USB E: s'est déconnecté (événement Windows USBHUB3 à 14:31) et la VM Docker est tombée. Après récupération,
   le lakehouse était intact (`SILVER_REPORT OK`) et **Airflow a repris la tâche tout seul**.
3. La reprise a révélé deux défauts, corrigés :
   - une demande `DONE` dans la source est désormais ignorée ;
   - sur une demande `IN_PROGRESS`, le `VACUUM` porte sur toutes les tables du périmètre.
4. Le journal `ops.erasure_audit` de ces deux demandes montre `rows_before = 0` : les lignes avaient déjà été supprimées
   avant l'interruption. **Il n'a pas été retouché.** La preuve « avant » est le dry-run sauvegardé avant le run
   ([erasure_dry_run_before.json](../evidence/erasure_dry_run_before.json)), recoupé par les `numDeletedRows`.
   Correctif : l'audit « avant » est maintenant écrit **avant** toute suppression et n'est jamais écrasé. Il a été testé
   de bout en bout sur une demande n°3 au sujet fictif (MMSI 999999999, aucune donnée).
5. Bug du rattrapage CDC corrigé : `bronze_cdc` et `bronze_weather` ignoraient `--available-now`, et les requêtes en mode
   `--available-now` s'exécutent maintenant **dans l'ordre**, Bronze avant Silver.

Autres éléments du pack :
- Pseudonymisation dès Silver (WP4).
- Rétention : `retention.py`, qui couvre désormais aussi le **coffre**, 12 mois après la dernière observation.
- Vue de droit d'accès `gold.v_subject_access` (13 tables, générée depuis le registre).
- Journal `ops.erasure_audit`.
- Documents RGPD de ce dossier.

## T9.4 — Démonstration
Voir le [script des scènes 6 et 8](demo_script.md) (3 min, sous les 4 min). Les preuves de secours sont dans
`docs/evidence/`. Le chronométrage en conditions réelles reste à faire sur la machine de test (T10.6).

## Commandes
```bash
make db-roles rbac security-tests     # droits PostgreSQL, Superset / Grafana / Airflow, tests d'accès
make catalog-docs                     # catalogue généré et contrôlé
make cdc-sync erasure-dry-run         # dev : propager les demandes, simuler l'effacement
make governance-run                   # DAG réel (SUPPRIME des données) — arrêter le streaming avant (démonstration)
```
