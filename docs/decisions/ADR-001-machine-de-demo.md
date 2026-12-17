# ADR-001 — Machine de développement vs machine de test/démo

- Date : 18/11/2026
- Statut : accepté

## Contexte
La machine de développement (7,7 Go RAM, 3,7 Go pour Docker, 11,6 Go disque libre) est sous le minimum du plan (§6.4 : 16 Go RAM, 40 Go disque).
Le projet sera testé et démontré sur une autre machine, plus performante.

## Décision
- **Développement** sur la machine actuelle : code, tests unitaires, et chaque service vérifié **isolément** ou par petits groupes, avec des limites mémoire réduites (profil `dev`).
- **Tests d'intégration complets, E2E et démo** sur la machine performante, avec les profils et limites du plan (§6.2).
- Les valeurs de mémoire sont paramétrées dans `.env` (pas en dur) pour passer d'une machine à l'autre sans modifier le code.

## Conséquences
- Chaque étape « Verify » qui demande la stack complète sera marquée « à confirmer sur la machine de test ».
- Prévoir une session de validation sur la machine de test au plus tard à la porte G1 (25/11) pour mesurer `docker stats`.
- Recommandé sur la machine actuelle : `.wslconfig` avec `memory=6GB` et nettoyage du cache de build Docker.
