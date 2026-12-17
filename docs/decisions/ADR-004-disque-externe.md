# ADR-004 — Projet et données Docker sur le disque externe E: (exFAT)

- Date : 18/11/2026
- Statut : accepté

## Contexte
Disque interne C: plein (9 Go libres). Disque externe TOSHIBA 1,8 To (USB 3.0, **exFAT**) disponible.

## Décision
- Projet déplacé dans `E:\P_BIG_DATA` (copie vérifiée : 167 fichiers, octets identiques).
- Disque virtuel Docker Desktop (`docker_data.vhdx`, 20,8 Go) déplacé dans `E:\DockerDesktop` (Settings → Resources → Advanced).
  Test préalable : WSL2 importe et exécute bien un VHDX posé sur exFAT.
- Git : `safe.directory = E:/P_BIG_DATA` (exFAT n'enregistre pas les propriétaires).

## Conséquences
- C: : 9 Go → 33,6 Go libres. Images, volumes (Kafka, PostgreSQL, lakehouse) et topics conservés ; profil `core` healthy en 124 s depuis E:, 13 tests verts, smoke Delta OK.
- **Ne jamais débrancher E: avec Docker démarré** (exFAT sans journal → risque de corruption du VHDX) : Quit Docker Desktop puis `wsl --shutdown`.
- La lettre de lecteur doit rester **E:**.
- Disque mécanique USB : I/O plus lentes que le SSD ; acceptable en dev. La RAM (7,7 Go) reste la limite → tests complets sur la machine performante (ADR-001).
