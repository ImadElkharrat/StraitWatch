# ADR-005 — NiFi 2.12 déployé « as code » par l'API REST ; pas de passerelle Python

- Date : 18/11/2026
- Statut : accepté

## Contexte
T2.1 était time-boxé à 1 jour avec repli sur une passerelle Python (plan §4.1). Deux blocages rencontrés : (1) aisstream envoie
des trames **binaires** (non routées par défaut), (2) **HTTP 429** sur reconnexions rapides. Les deux sont résolus dans la configuration.

## Décision
- NiFi reste l'outil d'ingestion live + rejeu + météo ; Debezium pour le CDC.
- Les flux sont construits par `tools/nifi_deploy.py` (idempotent : teardown puis rebuild) plutôt que dessinés à la main ;
  la définition exportée (`infra/nifi/flows/straitwatch.json`) sert d'artefact pour le rapport et la revue.
- Clé aisstream : variable d'environnement lue par Expression Language — jamais dans le flux ni ses paramètres.
- L'enregistreur Python (T0.4) reste en parallèle (2 connexions sur la même clé : acceptées par aisstream, vérifié).

## Conséquences
- Pas de passerelle Python nécessaire ; la règle du cahier des charges est couverte deux fois (NiFi + Debezium).
- Mémoire : NiFi ≈ 0,9 Go → sur la machine de dev, ne pas lancer NiFi en même temps que Spark (voir docs/ingestion.md).
