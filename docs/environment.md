# Environnement de développement (T0.3) — mesuré le 18/11/2026

| Élément | Mesuré | Exigé par le plan (§6.4) | Statut |
|---|---|---|---|
| RAM physique | **7,7 Go** | ≥ 16 Go (idéal 32 Go) | ❌ insuffisant |
| Mémoire allouée à Docker (WSL2) | **3,7 Go** (pas de `.wslconfig`) | ≈ 12 Go | ❌ |
| CPU | i5-1235U, 10 cœurs / 12 threads | ≥ 4 cœurs | ✅ |
| Disque libre C: | **11,6 Go** | ≥ 40 Go SSD | ❌ |
| Docker | 29.8.2, Compose v5.5.1, backend WSL2 | — | ✅ |
| Docker occupé | images 12,6 Go, build cache 5,4 Go (5,2 Go récupérables) | — | ⚠ |
| Java hôte | 25.0.4 | 17 ou 21 pour Spark 4.1 | ⚠ Spark tournera en conteneur |
| Python hôte | 3.14.5 (pyspark 4.2.0 installé) | 3.11–3.12 | ⚠ tests Spark en conteneur |
| Git | 2.54 | — | ✅ |

## Conséquence
Le profil `core` seul est estimé à ≈ 7,6 Go dans le plan : il ne tient pas sur cette machine.
Décision à prendre (voir ADR à créer) : machine de démo plus puissante, et/ou profil « lite » réduit.

## Stockage (ADR-004)
Projet dans `E:\P_BIG_DATA`, données Docker dans `E:\DockerDesktop` (exFAT). C: : 33,6 Go libres après migration.

## Décision (ADR-001)
Tests complets et démo sur une **machine plus performante** (caractéristiques à renseigner : RAM, CPU, disque, OS).
Cette machine sert au développement et aux tests unitaires / par service.

## Mesures du profil `core` (G1, machine de dev, 18/11/2026, au repos)
| Service | Mémoire utilisée / limite dev |
|---|---|
| kafka | 439 Mo / 768 Mo |
| connect (Debezium) | 665 Mo / 768 Mo |
| spark-master | 241 Mo / 384 Mo |
| spark-worker | 195 Mo / 1 Go (2 cœurs, 768 Mo pour les exécuteurs) |
| pg-ops / pg-meta | 33 / 31 Mo / 256 Mo |
| ais-recorder | 30 Mo / 128 Mo |
| **Total** | **≈ 1,6 Go** (démarrage complet en 114 s) |

Disque : images Docker 15,6 Go après WP1 ; C: 9,0 Go libres. Nettoyage effectué le 18/11 : cache de build + images Debezium 2.7 (accord de l'utilisatrice).
Windows : pas de `make` installé → commandes lancées à la main (équivalentes au `Makefile`) ; `MSYS_NO_PATHCONV=1` requis dans Git Bash pour `docker exec`.
