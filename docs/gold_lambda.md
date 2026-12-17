# Gold et architecture Lambda (WP5)

Vérifié le 18/11/2026 sur la machine de dev. Logique métier partagée : `src/straitwatch/transforms/{kpis,anomalies}.py` ;
couche vitesse `streaming/gold_rt.py` ; couche batch `batch/{gold_batch,cube,reconcile}.py` ; SQL `sql/gold/{cube,unified_view}.sql` ;
seuils `config/thresholds.yaml` ; statuts de réconciliation : ADR-007.

## Couches

| Couche | Tables | Propriétés |
|---|---|---|
| Vitesse (streaming, 10–30 s) | `gold.traffic_minute_rt`, `gold.traffic_hourly_rt`, `gold.vessel_last_position` (+ PostgreSQL `rt.kpi_minute`, `rt.vessel_last_position`, `rt.anomaly_feed`) | fenêtres sur `event_ts` avec watermark (2 min / 10 min), `approx_count_distinct` (rsd 0,02), mode update → MERGE ; silence AIS évalué sur l'horloge des événements |
| Batch (horaire) | `gold.traffic_hourly_batch` (messages, navires exacts, vitesse moyenne, **transits G1 EB/WB**), `gold.transits`, `gold.congestion_hourly`, `gold.cube_traffic` | MERGE limité à la fenêtre (y compris suppression des lignes qui n'existent plus) → **idempotent** (hash de contenu identique) |
| Partagé | `gold.anomaly_events`, `gold.batch_state`, `gold.reconciliation_audit` (+ `ops.reconciliation`) ; vue unifiée `sql/gold/unified_view.sql` | — |

Anomalies : `AIS_SILENCE` (≥ 15 min sans message après SOG > 3 kn, vitesse), `POSITION_JUMP` (vitesse implicite > 60 kn et > 1 NM, batch), `LOITERING` (SOG < 1 kn ≥ 60 min hors ports et hors zone d'attente de Tanger Med, batch). `event_id` déterministe → MERGE idempotent.

## Vérifications (critères du plan §8 WP5)

| Tâche | Critère | Mesuré |
|---|---|---|
| T5.1 couche vitesse | dernière position ≥ 95 % des navires actifs ; KPI minute ≈ 10 s | ✅ **155/155 navires actifs (100 %)** ; 5 600 messages = 1 870 minutes (`rt.kpi_minute`). Cadence 10 s : déclencheur configuré, **à mesurer en continu sur la machine de test** (ADR-006 ; ici exécutions *available-now*) |
| T5.2 couche batch | relancer une heure → hash identique ; tests sur trajectoires synthétiques | ✅ 2 exécutions → hash `20512a8183877b71` identique ; tests EB / WB / sans franchissement / hors porte / trou de 30 min. Réel : **5 transits (2 EB, 3 WB)**, congestion sur 7 h |
| T5.3 cube | total général (gid = 31) = sommes de la table horaire | ✅ 6 grouping sets, 432 lignes ; **5 600 messages et 5 transits = table horaire** ; 402 navires, 91 anomalies |
| T5.4 réconciliation | expérience de retard : écart visible puis résorbé ; audit OK → WARN → OK | ✅ base : 6 heures OK (navires HLL < 1 %) ; **300 messages en retard de 10–45 min via Kafka → Bronze → Silver → vitesse** : heure 20 h **vitesse 23 vs batch 312 → WARN** ; **servi 312 = batch → OK** ; watermark avancé à 21:00 |
| T5.5 anomalies | chaque règle déclenchée exactement une fois sur les fixtures | ✅ saut, flânerie, silence : 1 événement chacun, leurres ignorés (navire au mouillage, arrêt trop court, navire à l'arrêt silencieux) ; réel : 82 silences, 5 sauts, 4 flâneries |
| T5.6 parité | même échantillon : KPI vitesse ≈ batch | ✅ messages horaires **identiques**, navires dans la tolérance HLL ; total minute = nombre de lignes |

Tests : **42/42**.

## Défauts trouvés et corrigés pendant WP5
1. **Ordre des zones** dans `config/aoi.yaml` : la boîte « détroit » contenait le cercle « Tanger Med » et passait en premier → aucune position jamais classée Tanger Med (congestion vide). Ordre corrigé (zone la plus précise d'abord) puis **retraitement de `zone_id` en Silver** (`batch/silver_rezone.py`, 1 488 positions) et **rejeu de la couche vitesse** depuis Silver (plan §5.5).
2. Deux rapports d'un même navire **à la même seconde** (positions différentes) : clé dupliquée dans les transits et « saut » à Δt = 0 → une seule position par instant pour la logique de trajectoire (`one_report_per_instant`).
3. Le MERGE d'anomalies ne dédoublonnait pas sa source et ne nettoyait pas les faux positifs d'une règle corrigée → `dropDuplicates(event_id)` + suppression dans la fenêtre des événements batch plus produits ; réparation unique de 8 doublons.
4. `grouping_id()` renvoie un BIGINT → conversion explicite.

## Limites observées
- **Couverture** : heures 13 h et 16 h absentes (pannes Docker) ; beaucoup de `AIS_SILENCE` (82) dus aux trous de couverture côtière — sévérité « low », seuil à calibrer (T6.1).
- La ligne de base de congestion (p90 même heure de la semaine) n'a qu'un échantillon par heure → indice = 1 tant que < 4 semaines d'historique.
- Machine de dev : chaque étape lancée séparément (`tools/oneshot.sh`, mode `--available-now`) pour éviter les pannes Docker.
