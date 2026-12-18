# ADR-007 — Statuts de la réconciliation vitesse / batch

- Date : 18/11/2026
- Statut : accepté

## Contexte
Le plan (§5.4) avance le watermark batch « seulement s'il n'y a pas de FAIL », avec des seuils symétriques (messages 1 % / 3 %).
Or une couche vitesse **en dessous** du batch est le comportement normal de Lambda : les données en retard au-delà du watermark de streaming sont ignorées par la couche vitesse et rattrapées par le batch. Traiter ce cas en FAIL bloquerait le watermark dès le premier message en retard, sans jamais se débloquer.

## Décision
| Écart (vitesse − batch) / batch | Statut | Interprétation |
|---|---|---|
| \|d\| ≤ seuil OK | OK | — |
| d < 0 au-delà du seuil | **WARN** | données tardives écartées par le watermark (attendu) |
| 0 < d ≤ seuil WARN | WARN | léger excès côté vitesse |
| d > seuil WARN | **FAIL** | la couche batch a perdu des données → watermark bloqué + alerte |

Une 3ᵉ métrique `served_msgs` compare la **vue unifiée après le run** au batch : elle doit être OK (l'écart servi revient à 0).
Horloge par défaut = dernier `event_ts` de Silver (un rejeu se comporte comme le live) ; `--clock wall` en production.

## Conséquences
L'audit montre `OK → WARN → OK` lors de l'expérience de données tardives, avec la cause écrite dans `note`. Seule une perte réelle côté batch bloque le watermark.
