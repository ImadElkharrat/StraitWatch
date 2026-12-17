# Bronze (WP3) — raw, lossless, replayable

Vérifié le 18/11/2026 sur la machine de dev. Code : `src/straitwatch/streaming/{app,bronze}.py`, `src/straitwatch/batch/{landing_loader,maintenance,bronze_reconcile}.py`, catalogue des tables `src/straitwatch/common/tables.py`, DDL `sql/ddl/bronze.sql`.

## Tables

| Table | Écrite par | Contenu | pii_level |
|---|---|---|---|
| `bronze.ais_raw` | streaming `bronze_ais` (Kafka `ais.raw`) + backfill `recordings` | payload JSON tel que reçu, `source` (aisstream / replay / injector / recording), métadonnées Kafka, `ingest_ts`, `ingest_date`, `mmsi_token`, `source_file` | pseudonymous |
| `bronze.portops_cdc_{vessel_registry,port_calls,erasure_requests}` | streaming `bronze_cdc` (1 requête, foreachBatch, `txnAppId`) | enveloppe Debezium brute ; **tombstones conservés** (payload NULL, clé gardée) | personal |
| `bronze.weather_marine_raw` | streaming `bronze_weather` | réponse Open-Meteo par point de grille | none |
| `bronze.ais_history_dk` | batch `landing_loader dma` | archive DMA (S5) : 26 colonnes CSV en texte, `region = 'denmark'` | personal |
| `bronze.ref_mid_flag`, `ref_ports`, `ref_zones` | batch `landing_loader reference` | MID → pavillon (ITU, 292), ports de la zone (16), zones/portes de `aoi.yaml` (5) | none |

Toutes les tables sont créées explicitement (idempotent) avec les propriétés `straitwatch.owner`, `straitwatch.description`, `straitwatch.pii_level`, `straitwatch.layer`
(Spark réserve la clé `owner` → espace de noms `straitwatch.*`), partition `ingest_date`, et `delta.autoOptimize.{optimizeWrite,autoCompact}` sur les tables écrites en streaming.

## Exécution
```bash
docker compose --profile core --profile stream up -d kafka spark-streaming     # 3 requêtes Bronze (dev : local[2])
spark-submit .../batch/landing_loader.py reference|recordings|dma              # landing → Bronze, idempotent par fichier
spark-submit .../batch/bronze_reconcile.py                                     # Kafka vs Bronze
spark-submit .../batch/maintenance.py --layer bronze                           # OPTIMIZE + VACUUM (rétention config/retention.yaml)
```

## Vérifications (critères du plan §8 WP3)

| Tâche | Critère | Mesuré |
|---|---|---|
| T3.1 `bronze_ais` | après 10 min, Bronze = offsets Kafka consommés ; redémarrage en plein flux → ni doublon ni trou | ✅ 1 200 messages injectés à 2 msg/s pendant 10 min, application **tuée (`docker kill`) à mi-parcours** puis relancée 22 s plus tard : `ais.raw` **2 270 Kafka = 2 270 Bronze, 0 doublon, 0 trou** sur les 3 partitions |
| T3.2 `bronze_cdc` | comptes = offsets ; delete et tombstone présents | ✅ registry 79 = 79 (2 tombstones), port_calls 146 = 146 (15 tombstones), erasure 2 = 2 ; écriture idempotente testée (lot rejoué ignoré) |
| T3.3 référentiels + backfill | tables remplies, comptes journalisés | ✅ 292 MID, 16 ports, 5 zones ; enregistrements : 3 fichiers → 3 806 lignes, **2e passage : 0 fichier rechargé** (idempotent). **DMA 15/11/2026 : 15 565 393 lignes, 3 249 MMSI, 00:00:00 → 23:59:58, 0 jeton NULL, chargé en 565 s** (dézippage 2,8 Go compris) |
| T3.4 maintenance | moins de fichiers après OPTIMIZE ; le streaming continue | ✅ OPTIMIZE manuel `ais_history_dk` : **22 fichiers → 1** (499 Mo) ; auto-compaction `ais_raw` : **50 fichiers → 1** à la 1re compaction, 29 compactions en 1 h ; OPTIMIZE + VACUUM exécutés **pendant le streaming** (≈ 40 min), 0 exception côté streaming |

`bronze.ais_raw` par source après WP3 : recording 3 806 · injector 1 200 · replay 646 · aisstream 424 (les doublons entre sources sont retirés en Silver par `msg_id`).

## Volume (ADR-002)
`bronze.ais_history_dk` (1 jour) : 15,57 M lignes — Class A 13,86 M · Base Station 0,97 M · Class B 0,48 M · AtoN 0,26 M (stations et balises filtrées en Silver).
Projection 7 jours sur la machine de test : ≈ 110 M lignes. L'archive brute reste dans `data/landing/dma/` (git-ignoré, 0,57 Go zip + 2,8 Go CSV).

## Constats
1. **Conflit d'auto-compaction** (risque R7) : un writer batch et le streaming auto-compactent la même table → `ConcurrentDeleteReadException` dans le hook post-commit (l'écriture elle-même est validée). Correctif : `spark.databricks.delta.autoCompact.enabled=false` dans les jobs batch ; la compaction reste au streaming et à `maintenance.py`.
2. Fichiers d'enregistrement coupés par les pannes Docker (gzip sans fin) : lus ligne à ligne, lignes complètes récupérées (`read_gzip_lines`, testé).
3. NGA World Port Index indisponible (HTTP 503) → référentiel régional (`data/reference/ports_strait.csv`, coordonnées approximatives) + `tools/fetch_reference.py` pour réessayer.
4. Téléchargement DMA : ~570 Mo/jour, connexion instable → `curl -C -` en boucle (reprise au dernier octet) ; une erreur de montage (`data` → `/landing`) avait donné un chargement *vide mais réussi* : le loader échoue désormais si aucun fichier n'est trouvé.
5. Machine de dev : streaming en `local[2]` (une JVM, ~0,9 Go) ; sur la machine de test, `STREAMING_MASTER=spark://spark-master:7077`.
