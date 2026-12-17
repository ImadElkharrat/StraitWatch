# Registre des activités de traitement (RGPD, art. 30) — StraitWatch

Contexte : projet académique (EMSI, « Processus décisionnel Big Data »). Le RGPD est le cadre demandé par le sujet ; la
loi marocaine **09-08** (CNDP) est le contexte local. Les rôles ci-dessous sont **fictifs** et servent à la démonstration.

| Rubrique | Traitement T1 : surveillance du trafic AIS | Traitement T2 : escales portuaires (port-ops, CDC) |
|---|---|---|
| Responsable de traitement | StraitWatch (équipe projet), autorité portuaire fictive | opérateur portuaire fictif (`portops`) ; StraitWatch est destinataire |
| DPO / contact | rôle `dpo_auditor` | idem |
| Finalités | indicateurs de trafic du détroit de Gibraltar (transits, congestion), détection d'anomalies de navigation, ETA à la porte | rapprocher escales déclarées et trafic observé (ETA déclarée vs prédite, P1) |
| Base légale | intérêt légitime (sécurité et fluidité maritimes) ; données AIS diffusées publiquement par obligation SOLAS | exécution des missions de l'opérateur portuaire |
| Personnes concernées | propriétaires ou exploitants de **navires de plaisance et de pêche** identifiables par le MMSI (les navires de commerce sont des personnes morales) | capitaines, agents maritimes, propriétaires |
| Catégories de données | MMSI, nom, indicatif, IMO (identifiants) ; positions, vitesse, cap, horodatage (données de localisation) | nom du capitaine, nom/e-mail/téléphone de l'agent et du propriétaire, escales, ETA déclarée |
| Données sensibles (art. 9) | aucune | aucune |
| Sources | aisstream.io (flux temps réel), enregistrements propres (rejeu), archive AIS de l'Autorité maritime danoise (DMA) | base `portops` via Debezium |
| Destinataires | équipe projet selon la [matrice d'accès](access_matrix.md) ; aucun destinataire externe | idem |
| Transferts hors UE / Maroc | aucun (traitement local, Docker sur poste) | aucun |
| Minimisation | identifiants **pseudonymisés dès Silver** (`vessel_token` = SHA-256(pepper ∣ MMSI)) ; identité seulement dans `vault.vessel_identity` (DPO) | contacts du propriétaire et de l'agent **supprimés** en Silver, e-mail de l'agent remplacé par un jeton `agent_ref`, nom du capitaine supprimé |
| Durées de conservation | voir la [politique de conservation](retention_policy.md) : Bronze 30 j, Silver 12 mois, Gold 24 mois, Kafka 7 j | idem (Bronze CDC 30 j) |
| Mesures de sécurité | secrets Docker, réseaux segmentés, comptes de service en lecture seule, RBAC Superset/Grafana/Airflow/PostgreSQL, coffre restreint, contrôles qualité, journal d'audit des effacements | idem, plus `REPLICA IDENTITY FULL` limité aux tables publiées, publication Debezium dédiée |
| Droits des personnes | accès : vue `gold.v_subject_access` + `vault.subject_token(mmsi)` ; effacement : [runbook](erasure_runbook.md) | effacement à la source, propagé par CDC |
| Analyse d'impact | [DPIA simplifiée](dpia_lite.md) | idem |
