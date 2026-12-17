# ADR-002 — Stratégie de volume : Gibraltar live + rejeu (A) + historique public massif (B)

- Date : 18/11/2026
- Statut : accepté

## Contexte
Spike aisstream (T0.2) : 0,24 msg/s sur l'AOI du plan, 0,54 msg/s et 114 MMSI/5 min sur une zone élargie.
La couverture aisstream dépend de récepteurs bénévoles côtiers (Algésiras, Gibraltar, Tanger Med, Ceuta, Malaga, Cadix) ;
élargir la zone ne suffit pas pour la règle GO (≥ 10 msg/s, plan §3.2) → NO-GO sur le volume, GO sur la qualité et la latence (~3,4 s).

## Décision
- **A** — Sujet inchangé (Gibraltar / Tanger Med). Abonnement aisstream sur la **zone d'ingestion élargie** (`config/aoi.yaml#ingest_bbox`),
  enregistreur 24h/24 (T0.4), **rejeu ×1–×60** pour la charge et la démo.
- **B** — Ajout d'une source **S5 : archives AIS publiques de l'Autorité maritime danoise** (CSV journaliers ≈ 570 Mo zippés,
  disponibles du 27/02/2025 au 15/11/2026), chargées en batch dans Bronze (`source = dma_history`, partition `region`).
  Usage : volume de la couche batch (dizaines de millions de lignes), tests de performance, et pré-entraînement / validation ML.
- Les KPI Gibraltar (transits G1, congestion Tanger Med) n'utilisent **jamais** les données danoises (filtre `region`).
- Toutes les sources du §4.1 sont conservées : S2 CDC port-ops, S3 météo Open-Meteo (testée OK), S4 référentiels.

## Conséquences
- Deux schémas AIS à normaliser vers le même `silver.ais_position` (JSON aisstream et CSV DMA) → deux parseurs, une seule logique de nettoyage (D5).
- Disque : 11,6 Go libres sur la machine de dev → 1 jour DMA en dev, ≥ 7 jours sur la machine de test ; lecture du zip en flux, écriture directe en Delta (pas de décompression sur disque).
- Le rapport indique honnêtement : volume live Gibraltar modeste (~46 k msg/jour), volume « Big Data » apporté par S5 et le rejeu.
- Le ML ETA reste sur Gibraltar (gate G1) ; les données danoises servent à tester le passage à l'échelle et éventuellement un modèle comparatif.
