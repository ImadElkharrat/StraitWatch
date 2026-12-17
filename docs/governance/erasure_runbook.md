# Runbook : demande d'effacement (art. 17), effacement par CDC

Code :
- Job : `src/straitwatch/batch/erasure.py` (plan B11).
- DAG : `straitwatch_governance_daily`, tâches `process_erasure_requests` → `verify_erasure`.
- Preuves : `ops.erasure_audit`, `DESCRIBE HISTORY`.

```
port DPO ─INSERT─► portops.erasure_requests ─Debezium─► Kafka ─► bronze.portops_cdc_erasure_requests ─► silver.erasure_requests (PENDING)
                                                                                                             │
     straitwatch_governance_daily (dry_run=false) ◄──────────────────────────────────────────────────────────┘
       1. lit le MMSI brut dans la demande source (job privilégié), statut IN_PROGRESS
       2. preuve AVANT : lignes et fichiers de données contenant le sujet, table par table
       3. source : DELETE port_calls / vessel_registry  ──► événements 'd' Debezium ──► MERGE delete en Silver
       4. lakehouse : DELETE dans les 13 tables à jeton (dérivées du registre) + Bronze CDC par MMSI
       5. serving : rt.vessel_last_position, rt.anomaly_feed, puis le coffre vault.vessel_identity
       6. REORG … APPLY (PURGE) + VACUUM RETAIN 0 HOURS (démonstration)
       7. preuve APRÈS : 0 ligne, anciens fichiers absents du disque, opération DELETE dans DESCRIBE HISTORY
       8. demande DONE + completed_at dans la source (──► CDC ──► Silver), lignes dans ops.erasure_audit
     verify_erasure : échoue s'il reste une ligne du sujet n'importe où (lakehouse, serving, coffre, source)
```

## Procédure
1. **Recevoir la demande** et vérifier l'identité du demandeur (hors système). Le DPO résout le MMSI en jeton si besoin :
   `SELECT vault.subject_token(<mmsi>);` sous le compte `dpo_auditor`.
2. **Droit d'accès (art. 15), si demandé** : lister les données du sujet via le Thrift Server ou SQL Lab, compte DPO ou
   `data_engineer` :
   `SELECT * FROM gold.v_subject_access WHERE subject_token = '<jeton>';`
3. **Enregistrer la demande dans le système source** :
   `INSERT INTO erasure_requests (subject_mmsi, note) VALUES (<mmsi>, 'demande du <date>');`
4. **Laisser le CDC la propager.** Sur la machine de test, le streaming le fait en continu. Sur la machine de dev :
   `tools/oneshot.sh stream "bronze_cdc,silver_cdc"`. Contrôle : la demande est `PENDING` dans `silver.erasure_requests`.
5. **Simuler** : déclencher le DAG avec `{"dry_run": true}`, ou lancer `tools/oneshot.sh job batch/erasure.py --dry-run`.
   Le résultat liste, table par table, ce qui serait effacé.
6. **Suspendre le streaming** (démonstration uniquement, à cause de `VACUUM RETAIN 0 HOURS`) :
   `docker stop spark-streaming`.
7. **Exécuter** : déclencher `straitwatch_governance_daily` avec `{"dry_run": false}`. Il faut le rôle `data_engineer` ou
   `admin` : le DPO n'a qu'un accès en lecture à Airflow.
8. **Vérifier** : `verify_erasure` est vert ; `ops.erasure_audit` montre `rows_after = 0` et `files_removed = n/n` ;
   la demande est `DONE` avec `completed_at` dans `portops`, puis dans Silver après le CDC.
9. **Relancer le streaming** : `docker start spark-streaming`. Le balayage du lendemain purge les événements CDC tardifs
   (images « before » des suppressions à la source).
10. **Répondre** au demandeur dans le délai d'un mois, et archiver la preuve.

## Requêtes de preuve
```sql
-- serving (dpo_auditor)
SELECT * FROM ops.erasure_audit WHERE request_id = <id> ORDER BY table_name;
-- lakehouse (Thrift / SQL Lab, data_engineer)
DESCRIBE HISTORY silver.ais_position;            -- opérations DELETE, REORG et VACUUM START/END
SELECT count(*) FROM gold.v_subject_access WHERE subject_token = '<jeton>';   -- 0
```

## Hors périmètre de l'effacement (copies temporaires, expirent seules)
- Topics Kafka (7 jours).
- Statistiques min/max des anciens journaux Delta (30 jours).
- États RocksDB du streaming (expiration du watermark).
- Fichiers d'enregistrement de rejeu (procédure de rétention de 30 jours).

Les **nouveaux** messages AIS du même navire seront ingérés de nouveau : il faut une liste d'opposition (P2, voir la DPIA).
