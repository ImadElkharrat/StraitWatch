# ADR-006 — Vérifications reportées sur la machine de test

- Date : 18/11/2026
- Statut : accepté

## Contexte
Sur la machine de dev (7,7 Go RAM, Docker sur disque USB exFAT, Oracle/SQL Server installés), le moteur Docker est tombé
5 fois (erreurs 500, arrêt de la VM `exit 135`) dès que plusieurs services lourds tournent ensemble ou qu'un job traite
plus de quelques millions de lignes.

## Décision
Les vérifications suivantes sont **implémentées et testées à petite échelle**, mais leur critère chiffré est **mesuré sur la machine de test** :

| Vérification | Résultat dev | À mesurer sur la machine de test |
|---|---|---|
| T4.5 latence CDC → Silver ≤ 30 s | exactitude ✅ (45/45, 108/108) ; latence ≈ 1 min (micro-lots 35–45 s) | latence avec Spark en cluster, profil `core` + `stream` |
| Archive DMA → `silver.ais_position_dk` (15,5 M lignes) | tranche 1 h ✅ (359 892 lignes, 135 s) | journée complète puis 7 jours |
| Ensemble Kafka + NiFi + Debezium + streaming simultanés | par petits groupes uniquement | stack complète (plan §6.2) |

## Conséquences
Chaque rapport de WP indique « à confirmer sur la machine de test » pour ces points ; une session de mesure est à planifier avant la porte G2 (02/12).
