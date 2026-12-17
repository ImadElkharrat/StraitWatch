# Silver et qualité des données (WP4)

Vérifié le 18/11/2026 sur la machine de dev. Code : `src/straitwatch/transforms/{parse_ais,clean_ais}.py` (logique métier partagée, D5),
`src/straitwatch/streaming/{silver,silver_cdc}.py`, `src/straitwatch/batch/{silver_backfill,silver_report}.py`,
`src/straitwatch/quality/{suites,runner}.py`, `src/straitwatch/common/pg.py`.

## Chaîne Silver AIS (même fonction en streaming et en batch)

```
Bronze ais_raw ─► parse_positions ─► clean_positions ─► dédoublonnage msg_id ─► porte qualité ─┬─► silver.ais_position (MERGE insert-only)
              └─► parse_statics ─► silver.ais_static (SCD2) + vault.vessel_identity (PostgreSQL)   └─► silver.ais_quarantine (raisons + payload)
                                                                         1 ligne / lot ─► gold.dq_results + ops.dq_results
```

- **Sentinelles → NULL** : lat 91, lon 181, SOG 102,3, COG 360, cap 511, statut 15, ROT −128. Une valeur *invalide* (ex. lat 95,5) est **conservée** pour que la porte la rejette — la mettre à NULL masquerait la donnée fausse.
- **Horodatage** : `try_to_timestamp` sur `time_utc` tronqué à 6 décimales (aisstream en envoie 9) — aucune exception en mode ANSI.
- **msg_id** = SHA-256(mmsi | event_ts | lat | lon | type) ; pour un payload illisible, SHA-256(payload) (deux messages cassés différents restent distincts).
- **Pseudonymisation** : `vessel_token` (clé poivrée) ; le MMSI brut ne sert qu'en mémoire pour la validation. Noms / indicatifs : **uniquement** dans `vault.vessel_identity`.
- **ship_type_group** dénormalisé depuis `silver.ais_static` courant (`UNKNOWN` tant qu'aucun message statique n'est arrivé) ; **zone_id** depuis `config/aoi.yaml`.
- **Archive DMA** : `parse_dma_positions` produit le même contrat → même nettoyage → table séparée `silver.ais_position_dk` (jamais mélangée aux KPI Gibraltar).

## Great Expectations (GX Core 1.24.1)

| Suite | Attentes | Effet |
|---|---|---|
| `silver_ais_position_blocking` | msg_id non nul et unique ; MMSI non nul et `^[2-7]\d{8}$` ; event_ts non nul ; lat/lon non nuls ; lat ∈ [−90, 90] ; lon ∈ [−180, 180] | échec ⇒ lignes en quarantaine avec la raison |
| `silver_ais_position_warn` | SOG non nul ≥ 90 % ; COG ≥ 80 % ; cap ≥ 40 % ; SOG ∈ [0, 60] ≥ 99,9 % | signalé dans `dq_results`, jamais bloquant |

- **Streaming** : GX sur le micro-lot pandas (`result_format=COMPLETE`) → les `msg_id` en échec décident de la quarantaine.
- **Batch** (gros volumes) : les mêmes règles en Spark décident ligne à ligne ; GX valide le DataFrame Spark (`SUMMARY`). Un test vérifie que **GX et les règles Spark rejettent exactement les mêmes lignes avec les mêmes raisons**.

## CDC → Silver

`silver.port_calls`, `silver.vessel_registry`, `silver.erasure_requests` : enveloppes Debezium appliquées par MERGE (dernier changement par clé selon `ts_ms` puis offset Kafka ; `d` ⇒ suppression ; mise à jour seulement si plus récente).
Minimisation : contacts propriétaires/agents et nom du capitaine supprimés, e-mail agent → `agent_ref` (jeton), MMSI → `vessel_token`.

## Vérifications (critères du plan §8 WP4)

| Tâche | Critère | Mesuré |
|---|---|---|
| T4.1 parse | tests unitaires dont JSON cassé → `parse_ok = false` | ✅ fixture réelle (308 lignes : 249 PositionReport, 3 classe B, 44 ShipStaticData, 3 StaticDataReport) + cas sales |
| T4.2 clean | un test par règle, **aucune exception sur données sales** (ANSI) | ✅ sentinelles, MMSI invalide, horodatage vide / 9 décimales, coordonnées hors bornes, JSON cassé ; session vérifiée `ansi.enabled=true` |
| T4.3 silver stream + backfill | parité stream / batch par `msg_id` ; lignes injectées en quarantaine avec raisons | ✅ **253 = 253 positions identiques**, **quarantaine identique (6 lignes, mêmes raisons)**, mêmes statiques. En réel : 4 856 positions, 4 856 `msg_id` distincts |
| T4.4 GX | données injectées ⇒ échec bloquant, `msg_id` en quarantaine, ligne de résultat | ✅ injection de 412 messages (20 coordonnées fausses, 4 JSON cassés, 12 doublons) : **400 contrôlés, 24 en quarantaine (20 + 4)**, `blocking_failed = true`, succès 93,9 %, ligne dans `gold.dq_results` **et** `ops.dq_results` |
| T4.5 silver_cdc | changements du simulateur visibles en ≤ 30 s ; rejouer Bronze reconstruit le même état | ✅ **exactitude** : après 60 opérations réelles, Silver = PostgreSQL (**45/45 escales**, statut et ETA ; **108/108 navires**) ; rejeu testé en unitaire (même état final). ⚠ **latence non atteinte sur ce PC** : micro-lots de 35–45 s (≈ 1 min de bout en bout) → **à mesurer sur la machine de test** |
| T4.6 statiques + coffre | une ligne courante par navire ; noms seulement dans le coffre | ✅ 270 navires = 270 lignes courantes ; aucune colonne nom / MMSI / contact dans les 7 tables Silver ; coffre : 271 navires dont 263 nommés |

Tests : **36/36** (`tests/unit`, `tests/parity`) dans l'image `straitwatch/spark:0.2.0`, hors réseau.

## Archive DMA → `silver.ais_position_dk` (S5)
- **Tranche d'une heure** (15/11/2026 00:00–01:00, `--dma-hour 00`) traitée sur la machine de dev : **359 892 positions uniques**, **1 790 en quarantaine** — GX : **931 MMSI invalides**, **888 positions « non disponibles »** (lat 91 / lon 181), 29 lignes cumulant les deux ; succès **99,5 %**, `blocking_failed = true`, ligne `batch` dans `gold.dq_results` et `ops.dq_results` ; **135 s**.
- **Journée complète (15,5 M lignes)** : le moteur Docker est tombé après ~15 min sur la machine de dev ; le MERGE n'a **rien** validé (atomicité Delta vérifiée : table vide, invariants Silver intacts). → à exécuter sur la machine de test (ADR-006). Le MERGE insert-only sur `msg_id` permet de compléter sans doublon.

## Défauts trouvés et corrigés pendant WP4
1. Les règles bloquantes étaient construites à l'import du module (colonnes Spark sans session) → fonction `blocking_rules()`.
2. Tous les payloads illisibles partageaient le même `msg_id` → 4 messages cassés fusionnés en 1 → identifiant = hachage du payload.
3. L'injecteur donnait la même heure à tous les messages → collisions de `msg_id` sur les navires à quai → décalage commun qui garde l'espacement.
4. Un fichier d'enregistrement corrompu au milieu (`zlib.error`, pas seulement tronqué) faisait planter le simulateur, l'injecteur et le chargeur → toléré partout.
5. GX 1.24 (pydantic v1) : `model_copy` indisponible → `copy.deepcopy`.

## Limites de la machine de dev
- Le moteur Docker est tombé à nouveau (dont un arrêt `exit 135` de la VM) quand Kafka + Debezium + streaming tournaient ensemble avec < 1 Go libre côté Windows. Les tests ont été faits par petits groupes de services ; après redémarrage du PC, Oracle doit être arrêté (SQL Server demande les droits administrateur).
- Le streaming tourne en `local[2]` dans une seule JVM limitée à 1–1,5 Go.
