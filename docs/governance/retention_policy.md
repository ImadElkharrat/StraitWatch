# Politique de conservation (T9.3)

Configuration : `config/retention.yaml`. Application : `batch/retention.py` (tâche `retention` du DAG
`straitwatch_governance_daily`, en dry-run par défaut), puis `VACUUM` de maintenance.

| Données | Où | Durée | Justification | Mécanisme |
|---|---|---|---|---|
| Messages AIS bruts (MMSI et nom en clair) | `bronze.ais_raw`, `bronze.ais_history_dk` | **30 jours** (`bronze_days`) | rejouer Silver après un bug ou une évolution de schéma | `DELETE … WHERE ingest_date < today - 30 j` |
| Enveloppes CDC (contacts propriétaire et agent) | `bronze.portops_cdc_*` | 30 jours | idem ; minimisation en Silver | idem |
| Quarantaine (payload brut et motifs) | `silver.ais_quarantine` | **30 jours** (`quarantine_days`) | analyse qualité ; même sensibilité que Bronze | `DELETE … WHERE quarantine_date < …` |
| Positions pseudonymisées | `silver.ais_position`, `silver.ais_position_dk` | **12 mois** (`silver_months`) | saisonnalité du trafic, entraînement du modèle | `DELETE … WHERE event_date < …` |
| Agrégats Gold | `gold.traffic_*`, `gold.anomaly_events` | **24 mois** (`gold_months`) | indicateurs de tendance | `DELETE` sur la colonne de temps |
| Topics Kafka | `ais.raw`, `portops.public.*`, `weather.marine.raw` | **7 jours** (`ais.dlq` : 14 j) | tampon de rejeu | `retention.ms` (infra/kafka/create_topics.sh) |
| Historique Delta (time travel) | toutes les tables | **7 jours** (`vacuum_retain_hours: 168`) | retour arrière en cas d'erreur | `VACUUM` de maintenance |
| Journaux Delta (`_delta_log`) | toutes les tables | 30 jours (valeur par défaut de Delta) | intégrité des versions | nettoyage aux checkpoints |
| Enregistrements bruts de rejeu | `data/recordings/` (hôte), `/lakehouse/landing` | **30 jours**, comme Bronze (procédure manuelle) | démonstration hors ligne | suppression des fichiers |
| Coffre d'identités | `vault.vessel_identity` | **12 mois** après la dernière observation (`silver_months`) | traduire un jeton en identité (demande d'accès ou d'effacement) | `retention.py` (DELETE sur `last_seen`) ; supprimé aussi par l'effacement |
| Demandes d'effacement | `silver.erasure_requests` et `ops.erasure_audit` (jeton uniquement) ; `portops.erasure_requests` (MMSI brut, système du port) ; `bronze.portops_cdc_erasure_requests` (MMSI brut, 30 jours) | **3 ans** pour la preuve pseudonyme | preuve de traitement de la demande (responsabilité, art. 5.2) ; aucune donnée de position | Bronze : rétention de 30 jours ; source : politique de l'opérateur portuaire |

## Effacement à la demande (art. 17)
- **Démonstration** : `erasure.vacuum_retain_hours: 0`. Les fichiers contenant le sujet sont **retirés physiquement
  immédiatement** (`REORG … APPLY (PURGE)` puis `VACUUM RETAIN 0 HOURS`). Il faut
  `spark.databricks.delta.retentionDurationCheck.enabled=false`, réservé à la démonstration.
- **Production** : `vacuum_retain_hours: 168`. Les lignes disparaissent tout de suite des lectures ; les fichiers sont
  supprimés au `VACUUM` suivant, au plus tard sous 7 jours. Le délai légal (« dans les meilleurs délais », un mois au plus)
  est respecté.
- Avec une rétention de 0 heure, `VACUUM` peut supprimer les fichiers d'une écriture en cours. Sur la machine de test,
  il faut donc **suspendre le streaming** pendant la démonstration d'effacement (voir le runbook).

## Données résiduelles connues (documentées dans la DPIA)
- Les **topics Kafka** gardent les messages du sujet jusqu'à 7 jours. Les **statistiques min/max** des anciens journaux
  Delta peuvent contenir le jeton jusqu'à 30 jours, et les **états RocksDB du streaming** jusqu'à expiration du
  watermark.
- Ces copies sont **pseudonymes**, sauf les topics Kafka. Elles expirent toutes automatiquement.
