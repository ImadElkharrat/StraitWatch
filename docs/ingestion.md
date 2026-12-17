# Ingestion (WP2) — sources → Kafka

Vérifié le 18/11/2026 sur la machine de dev. Sources du plan §4.1 + ADR-002.

## Flux

| Source | Outil | Topic Kafka | Code / config |
|---|---|---|---|
| S1 AIS live (aisstream.io) | NiFi `ais_live` (ConnectWebSocket → PublishKafka) | `ais.raw` (clé = MMSI, en-tête `source=aisstream`) ; erreurs → `ais.dlq` | `tools/nifi_deploy.py`, export `infra/nifi/flows/straitwatch.json` |
| S1b Rejeu AIS (enregistrements) | NiFi `ais_replay` (ListFile → … → ControlRate → PublishKafka) | `ais.raw` (en-tête `source=replay`) | idem, paramètres `infra/nifi/parameters/straitwatch.json` |
| S2 Port-ops PostgreSQL (CDC) | Debezium 3.7.1 sur Kafka Connect | `portops.public.{vessel_registry,port_calls,erasure_requests}` | `infra/postgres/ops_schema.sql`, `infra/connect/portops-cdc.json`, `infra/connect/register.sh`, `simulators/portops_sim.py` |
| S3 Météo marine (Open-Meteo) | NiFi `weather_poll` (InvokeHTTP horaire → SplitJson) | `weather.marine.raw` (clé = point de grille) | idem — *Weather data by Open-Meteo.com (CC BY 4.0)* |
| Outil de test | `tools/inject_late_data.py` (retards, doublons, désordre, coordonnées invalides, JSON cassé) | `ais.raw` (en-tête `source=injector`, `defect=…`) | tests `tests/unit/test_injector.py` |

Commandes :
```bash
python tools/nifi_deploy.py deploy                 # (re)construit les 3 flux, démarre ais_live + weather_poll
python tools/nifi_deploy.py deploy --replay-dir /data/sample --replay-filter 'spike_.*' --replay-speed 10
python tools/nifi_deploy.py start ais_replay       # rejeu ; reset-replay pour rejouer les mêmes fichiers
python tools/nifi_deploy.py export                 # exporte flux + paramètres (vérifie l'absence de la clé)
bash infra/connect/register.sh                     # (ré)enregistre le connecteur Debezium
python simulators/portops_sim.py --rate 30 --duration-min 5     # (ou image straitwatch/sims)
python simulators/portops_sim.py --erase <MMSI>    # demande d'effacement RGPD
python tools/inject_late_data.py --late-pct 8 --bootstrap localhost:29092
```

## Résultats des vérifications (critères du plan §8 WP2)

| Tâche | Critère | Mesuré |
|---|---|---|
| T2.1 `ais_live` | `ais.raw` reçoit du JSON en continu 10 min ; pas de backlog NiFi ; DLQ < 0,1 % | ✅ **424 messages en ≈ 10,5 min (≈ 0,67 msg/s)** (chiffre corrigé en WP3 d’après les offsets Kafka ; un premier comptage console donnait 439), plus grand trou 11 s, **DLQ = 0**. Backlog : non mesuré en fin de test (moteur Docker tombé, voir limites) |
| T2.2 `ais_replay` | Rejeu ×10 de l'échantillon = nombre exact en ≈ 1/10 de la durée | ✅ **646/646 messages en 170 s** pour 1 767 s enregistrées (**×10,4**) |
| T2.3 port-ops | 5 min de simulation → insert/update/delete ; PII Faker | ✅ 154 navires réels (ShipStaticData), 60 enregistrés dont 25 vers Tanger Med ; 148 opérations / 5 min |
| T2.4 Debezium | RUNNING ; c/u/d visibles + tombstone après delete | ✅ registry c=63 u=12 d=2 (2 tombstones) · port_calls c=47 u=69 d=15 (15 tombstones) · erasure c=1 u=1 — **identique aux opérations du simulateur (aucune perte)** |
| T2.5 météo (P1) | messages horaires dans `weather.marine.raw` ; attribution | ✅ 5 points de grille × 48 h (vagues ≤ 1,9 m) au 1er déclenchement ; période = 1 h ; attribution ci-dessus |
| T2.6 injecteur | test unitaire → comptes attendus | ✅ 5 tests verts ; envoi réel 210 = 210 offsets avec en-têtes `defect` |

## Constats techniques (à reprendre dans le rapport)

1. **aisstream envoie le JSON dans des trames WebSocket *binaires*.** La relation `text message` de NiFi ne reçoit rien ; il faut router `binary message`. (Le client Python décodait déjà les `bytes`.)
2. **aisstream répond `429 Too Many Requests` aux reconnexions rapides** et sa poignée de main peut dépasser 10 s → client NiFi réglé à 30 s de timeout, 1 tentative, maintenance de session toutes les 60 s.
3. **Clé API hors du flux** : référencée par `${AISSTREAM_API_KEY}` (variable d'environnement du conteneur, Expression Language) — vérifié : clé résolue (40 caractères) et absente de l'export ; le mot de passe du truststore est omis par NiFi.
4. Le **fichier horaire en cours** de l'enregistreur est un gzip incomplet → le rejeu ne liste que les fichiers inchangés depuis 2 min (`Minimum File Age`), les lecteurs Python tolèrent `EOFError`.
5. La confirmation d'abonnement aisstream (`SubscriptionConfirmation`, sans MMSI) arrive dans `ais.raw` sans clé : Bronze la garde (sans perte), Silver l'ignore (pas un message navire).
6. Kafka 4.3 : `kafka-console-consumer --property` est déprécié → `--formatter-property`.

## Limites sur la machine de dev
- NiFi (~0,9 Go) + Kafka + Debezium + enregistreur saturent la VM Docker (3,7 Go) et la RAM Windows (7,7 Go) : le moteur Docker est tombé deux fois. Oracle et SQL Server (≈ 3,3 Go) ont dû être arrêtés.
- Sur ce PC : lancer les services **par petits groupes** ; la stack complète tourne sur la machine de test (ADR-001).
- `coverage.csv` de l'enregistreur : une heure redémarrée apparaît sur deux lignes → à agréger par heure (heures 12–13 UTC du 18/11 perdues pendant les pannes Docker).
