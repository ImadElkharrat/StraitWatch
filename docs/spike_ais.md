# Spike AIS (T0.2) — mesure de faisabilité

Commande : `python tools/spike_ais.py --minutes 30 [--bbox … --tag wide]` (clé dans `.env`).
Résultats bruts : `docs/spike_ais_stats*.json`, cartes : `docs/spike_ais_positions*.png`.

| Mesure | AOI du plan — 30 min | Zone élargie — 5 min |
|---|---|---|
| Date (UTC) | 18/11/2026 10:31–11:01 | 18/11/2026 10:41–10:46 |
| Zone | 35.6–36.3 N, 6.2–5.0 W | 34.5–37.3 N, 8.0–2.0 W |
| Messages | 646 | 161 |
| Messages/s (moyenne) | **0,36** | **0,54** |
| Par type (msg/s) | Position 0,30 · ShipStatic 0,045 · StaticData 0,006 · ClassB 0,005 | Position 0,38 · ShipStatic 0,10 · StaticData 0,03 · ClassB 0,02 |
| MMSI distincts | **168 en 30 min** | 114 en 5 min |
| Délai de réception p50 / p95 / max | 3,4 s / 4,4 s / 18 s | 3,4 s / 4,0 s / 4,8 s |
| JSON invalides | 0 | 0 |
| Projection messages/jour | ≈ 31 000 | ≈ 46 000 |

Couverture (carte) : récepteurs côtiers — baie d'Algésiras/Gibraltar, Tanger Med, Ceuta, Malaga, Cadix ; peu de positions au centre du détroit et au large.

**Règle Go/No-Go (§3.2)** : GO si ≥ 10 msg/s **et** ≥ 150 MMSI en 30 min.
- MMSI : ✅ 168 ≥ 150
- Débit : ❌ 0,36 msg/s (≈ 28× sous le seuil) ; élargir la zone ne fait que doubler le débit.

**Décision** : NO-GO sur le volume, GO sur la qualité et la latence → **ADR-002** : sujet conservé, ingestion sur la zone élargie,
enregistreur 24h/24 + rejeu ×1–×60 (A) et historique public massif DMA en batch (B).
