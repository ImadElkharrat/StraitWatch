# Script de démonstration : scènes 6 (effacement RGPD) et 8 (catalogue), T9.4

Durée cible : **1 min 30 + 1 min 30 = 3 min**, sous la limite de 4 min.
- Pile B (`core` + `stream` + `orch`) pour la scène 6.
- Scène 8 : uniquement des fichiers et le Thrift Server (profil `serve`). OpenMetadata n'est pas utilisé (ADR-010).

## Préparation (T-30 min)
- [ ] Choisir le sujet : un navire présent dans `silver.ais_position` **et** dans `portops.vessel_registry`. La
      requête est dans `erasure_runbook.md`, étape 1. Noter son MMSI (`<MMSI>`) et son jeton (`<TOKEN>`).
- [ ] Lancer un **dry-run répété** : `make erasure-dry-run`, pour vérifier que le sujet est trouvé dans au moins 7 tables.
- [ ] Onglets ouverts : Airflow (`data_engineer`), terminal `psql` pg-ops, terminal beeline ou SQL Lab,
      `docs/governance/lineage.md` rendu (VS Code ou GitHub), `docs/data_dictionary.md`.
- [ ] **Preuves de secours** à l'écran dans un onglet : `docs/evidence/erasure_dry_run_before.json`,
      `erasure_verify.json`, `erasure_files_check.json`, `security_tests.md`.

## Scène 6 : effacement par CDC (1 min 30)
| Temps | Action | Ce qu'on montre / dit |
|---|---|---|
| 0:00 | `docker exec pg-ops psql -U ops -d portops -c "INSERT INTO erasure_requests (subject_mmsi, note) VALUES (<MMSI>, 'démo') RETURNING request_id, status"` | « Le DPO du port enregistre la demande dans **son** système. » |
| 0:15 | beeline : `SELECT request_id, status FROM silver.erasure_requests ORDER BY 1 DESC LIMIT 1` | Elle arrive en `PENDING` dans Silver **par Debezium**, en quelques secondes si le streaming tourne (dev : `make cdc-sync`). |
| 0:25 | `docker stop spark-streaming`, puis dans Airflow : *Trigger* `straitwatch_governance_daily` avec `{"dry_run": false}` | « 4 tâches : rétention, effacement, **vérification**, catalogue. » Montrer le graphe du DAG. |
| 0:40 | Pendant l'exécution : ouvrir `erasure_dry_run_before.json` | Périmètre : 13 tables à jeton **dérivées du registre**, Bronze CDC par MMSI, `serving`, coffre, source. |
| 1:05 | `DESCRIBE HISTORY silver.ais_position` | Opérations `DELETE` (avec le nombre de lignes), puis `VACUUM START` et `VACUUM END`. |
| 1:15 | `SELECT count(*) FROM gold.v_subject_access WHERE subject_token = '<TOKEN>'` → **0** ; `erasure_files_check.json` | « 0 ligne, et les fichiers ont **physiquement disparu** du disque. » Demande `DONE` avec `completed_at`. |
| 1:30 | `docker start spark-streaming` | Fin. |

Repli : si le DAG n'a pas fini, montrer le run déjà vert du 21/11 (`manual__2026-11-21T12:35…`, 4 tâches vertes) et les
3 fichiers de preuve.

## Scène 8 : catalogue, lineage, étiquettes (1 min 30)
| Temps | Action | Ce qu'on montre / dit |
|---|---|---|
| 0:00 | `docs/governance/lineage.md`, section « Chemin métier » | `kafka:ais.raw → bronze.ais_raw → silver.ais_position → gold.congestion_hourly → graphique → tableau de bord direction` |
| 0:25 | même fichier, « Pipeline complet » | 21 jobs ; le lineage est **vérifié** contre le registre (`make catalog-docs` échoue s'il manque une table). |
| 0:45 | beeline : `DESCRIBE bronze.ais_raw` puis `DESCRIBE silver.ais_position` | Commentaires `[PII]` sur `payload` et `kafka_key` en Bronze, seulement `[Pseudonymous]` en Silver : la pseudonymisation est visible dans le catalogue. |
| 1:05 | `SHOW TBLPROPERTIES gold.cube_traffic` | `straitwatch.owner`, `description` et `pii_level` sur la table elle-même (100 % des tables Gold). |
| 1:15 | `docs/governance/glossary.md` et `access_matrix.md` | Glossaire (AIS, MMSI, SOG, COG, Gate, Transit, Congestion index) ; matrice avec 43 tests d'accès réussis. |
| 1:30 | Fin | — |

## Chronométrage
À faire par l'équipe sur la machine de test (3 répétitions, plan T10.6), puis noter les temps ici :

| Répétition | Scène 6 | Scène 8 | Total | Remarques |
|---|---|---|---|---|
| 1 | | | | |
| 2 | | | | |
| 3 | | | | |
