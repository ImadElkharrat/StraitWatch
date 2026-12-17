# Résultats (alimenté au fil des WP — base du chapitre 11 du rapport)

## Revue du plan au 7 décembre 2026

La revue porte sur le dépôt au commit `23a9a50`, sa configuration Compose, les données livrées, les tests et les preuves versionnées. Les mesures des sections datées de novembre proviennent de la machine de développement.

| Lot | Éléments présents dans le dépôt | Critère restant ou différence avec le plan |
|---|---|---|
| WP0 | Spike, échantillons réels, enregistreur, décisions de périmètre | Validation déclarée le 18 novembre. La preuve écrite reste à déposer selon `docs/validation/README.md`. Les fichiers livrés contiennent 29, 646 et 161 messages. Ils ne constituent pas une heure continue. |
| WP1 | Profils Compose, secrets locaux, images épinglées, tests de fumée Delta | La durée de démarrage à froid comprend un téléchargement des images et dépend du réseau. Le seuil de 3 min du plan doit être mesuré séparément, images en cache. |
| WP2–3 | Flux NiFi en code, connecteur Debezium, simulateur, sujets Kafka, écritures Bronze, rapprochement des offsets et chargeurs de référence et d’archive | Le mode rejeu permet une démonstration sans clé AIS. L’archive DMA de novembre et le contenu des anciens volumes Docker sont externes au dépôt. |
| WP4 | Parseurs partagés, dédoublonnage, quarantaine, SCD2, application CDC, GX et tests de parité | Les suites GX implémentées portent sur les positions. Les suites dédiées aux messages statiques et aux escales prévues en T4.4 manquent. Le seuil CDC → Silver de 30 s reste à établir. |
| WP5 | Agrégats temps réel et batch, cube, anomalies, vue unifiée et audit de réconciliation | La configuration de développement active Bronze et Silver. Les requêtes `gold_rt_minute,gold_rt_hourly,last_position` doivent être activées pour alimenter les indicateurs temps réel. |
| WP6 | EDA, construction des labels, découpage temporel, GBT, Random Forest, MLflow et scoring batch | Le MAE de 6,12 min a été mesuré à Skagen sur 30 franchissements. Il ne valide pas la porte de Gibraltar. Scoring à chaud, dérive et KMeans sont hors de l’implémentation livrée (T6.5–T6.7). |
| WP7 | Trois DAG Airflow et serveur MLflow sur PostgreSQL | Dans le DAG principal, `refresh_thrift_catalog` et `trigger_catalog_ingestion` sont des `EmptyOperator`. L’enregistrement Thrift est une commande distincte. Le DAG de gouvernance porte la synchronisation des métadonnées Delta. |
| WP8 | Quatre tableaux Superset exportés, deux tableaux Grafana provisionnés, quatre règles d’alerte | Le profil optionnel Prometheus/exporters de T8.4 est absent. Un service HTTP sain ne prouve pas qu’un graphique renvoie des données. |
| WP9 | Registre de tables, glossaire, graphe de lineage, rôles, tests d’accès, jobs de rétention et d’effacement | ADR-010 retient un catalogue généré et un lineage déclaré. Le contrôle du registre couvre les tables Gold et le chemin Kafka → Superset. OpenMetadata et Marquez ne sont pas déployés. |
| WP10 | Tests unitaires et de parité, preuves partielles de reprise et scénario du volet gouvernance | Pas de cible `make e2e`, de suite d’intégration 10 000 messages ni de bilan complet des dix exercices de panne. Les mesures ×1/×10/×60, les trois répétitions, le rapport final, les diapositives, la vidéo de secours, la fiche de contribution et le tag `v1.0` restent à justifier ou à livrer. |

### Vérifications du 7 décembre

- Docker Desktop disposait de 12 processeurs logiques et de 15,6 Gio de mémoire. Les profils Compose ont passé la validation de configuration.
- Les 23 tests Python sans Spark, Ruff et les trois cellules exécutables du notebook EDA ont passé. Le contrôle du catalogue a trouvé un chemin de `ais.raw` à un graphique Superset et une couverture complète du registre.
- Une sélection de 23 tests des transformations, des outils de chargement et de leurs fonctions de référence a passé hors réseau dans l’image Apache Spark 4.1.4 avec Java 21. Le test de fumée du parseur et de la distance nautique a également passé.
- Les deux services PostgreSQL 16.15 étaient sains. Les trois tables attendues étaient publiées avec `wal_level=logical`. Les 10 tests d’accès PostgreSQL ont passé.
- Kafka 4.3.2 a créé les six sujets et les 22 entrées ACL. Un producteur local a rejoué les 836 messages livrés pendant le téléchargement de NiFi. Kafka a acquitté les 836 envois, confirmés par les offsets 268, 344 et 224 des trois partitions d’`ais.raw`. Les 9 tests d’accès Kafka ont passé.
- Après un redémarrage contrôlé, Kafka a retrouvé son état sain et les trois offsets étaient identiques. La reprise des consommateurs NiFi et Bronze reste à vérifier pour cet exercice.
- NiFi a démarré sans processeur invalide. Le rejeu ×10 a ajouté exactement les 836 messages attendus à `ais.raw`, et le flux météo a publié cinq messages. L’API Kafka Connect a confirmé que le connecteur Debezium `portops-cdc` et sa tâche étaient en état `RUNNING`.
- Le master Spark, son worker et Thrift sont sains avec une image locale assemblée à partir des versions épinglées. Superset a établi sa connexion Thrift. Le fichier complet de l’archive danoise du 15 novembre (571 968 851 octets) est disponible localement et la vérification CRC du ZIP a passé.
- Les tests de fumée Delta ont passé hors réseau et sur le cluster Spark, avec 100 000 lignes par exécution. Le catalogue Thrift contient 30 tables et 2 vues.
- Le rejeu local et le rejeu NiFi ont écrit un total de 1 672 messages AIS dans Bronze. Le rapprochement Kafka–Bronze a passé avec zéro écart, doublon d’offset ou trou sur les partitions contrôlées. Il a aussi confirmé 5 messages météo, 134 événements d’escale dont 12 tombstones, et 81 événements de registre dont 3 tombstones.
- La suite complète a passé dans l’image Spark, avec 55 tests unitaires et de parité. Silver AIS, Silver CDC, les agrégats Gold temps réel et les dernières positions ont terminé leur rejeu. Les simulations de rétention, d’effacement et de synchronisation du catalogue ont passé. Aucune demande d’effacement n’était ouverte.

### Reprise du 8 décembre

- Les images de projet Spark et Airflow ont démarré. Airflow a chargé les trois DAG sans erreur et ses quatre composants de santé répondent. MLflow a répondu après passage de 600 Mio à 1 Gio de mémoire.
- La base de restitution contient 193 dernières positions, 281 lignes d’indicateurs minute et deux résultats de qualité. Gold batch a traité les deux heures du rejeu, avec 615 positions agrégées en 29 lignes.
- Le rapprochement Gold a confirmé le statut `OK` pour les messages, les navires et les messages servis sur l’heure finalisée. Le cube a produit 129 lignes, avec le même total de 615 messages que la table horaire sur les deux heures.
- Les 15 requêtes de panneaux Grafana ont abouti. Une série qualité était vide sur la fenêtre historique choisie. L’injection de 20 messages, dont 5 JSON invalides et 5 positions hors limites, a produit un lot GX bloquant avec 10 rejets sur 15 lignes contrôlées.
- Le redémarrage du service de streaming a conservé les 1 692 offsets AIS, tous uniques. Le DAG principal a terminé ses 10 tâches. Les deux tâches vides signalées dans la revue conservent ce statut fonctionnel.
- Les 58 tests d’accès ont passé, dont 10 PostgreSQL, 13 Superset, 6 Thrift, 10 Grafana, 10 Airflow et 9 Kafka. Après correction du mode SASL dans l’export Superset et exécution du DAG ETA, les 34 graphiques ont tous renvoyé des données.
- Le DAG de gouvernance a exécuté ses quatre tâches en mode simulation. Le DAG ETA a construit 22 049 exemples correspondant à 32 franchissements dans la région de Skagen. Une liste d’hôtes autorisés explicite a résolu le refus HTTP 403 de MLflow pour le nom interne `mlflow`. Le DAG ETA a ensuite passé ses trois tâches, publié `champion` v1 et rechargé le modèle pour scorer 5 642 exemples. Le MAE de test est de 6,05 min, contre 11,21 min pour la ligne de base.
- Le DAG principal déclenché sur l’heure de l’injection a ignoré cinq tâches aval et enregistré une alerte critique. Les services `core`, `stream`, `serve` et `orch` sont restés en marche en mode rejeu à la fin de la vérification.
- Silver a contrôlé 3 053 366 enregistrements dédupliqués sur le sous-ensemble danois chargé, avec 11 617 entrées en quarantaine et 3 041 749 candidats à l’insertion.
- L’API du nouveau Superset a répondu après l’import avec 4 tableaux de bord, 34 graphiques et 9 jeux de données. Grafana a chargé 4 règles d’alerte, le contrôle de connexion de sa source PostgreSQL a passé et les 10 tests d’accès Grafana ont passé.

## Machine Learning — ETA jusqu'à la porte (WP6, 18–19/11/2026)

**Question (P1)** : dans combien de minutes un navire franchira-t-il la porte ? Comparé à la ligne de base physique
`distance ÷ vitesse de rapprochement`. Région de développement : **archive DMA, porte de Skagen** (ADR-008), choisie par l'EDA
(`notebooks/01_eda.ipynb`) : méridien 10,6° E, 57,74–57,90° N (limite sud relevée à la main pour exclure le port de Skagen).

### Données
| | |
|---|---|
| Silver DMA traité | 8 h (15/11/2026 00:00–07:59), 2 999 396 positions, 2 558 navires |
| Jeu d'entraînement | **20 011 positions, 30 franchissements** (label 0,1–120 min, moyenne 55,9 min) ; périmètre : rapprochement > 1 kn, ≤ 40 NM |
| Découpage **temporel par franchissement** | train 10 486 · valid 4 689 · test 4 836 (franchissements les plus récents) |
| Variables | distance à la porte, SOG, vitesse de rapprochement, ETA naïf, décalage en latitude, COG (sin/cos), heure (sin/cos), longueur, tirant d'eau, type de navire, sens |

### Résultats sur le jeu de test (`gold.ml_eval`, MLflow `straitwatch-eta`)

| Modèle | MAE (min) | RMSE | Erreur médiane | ±5 min |
|---|---|---|---|---|
| **GBT** (champion v1 ; maxDepth 4, 40 itérations, pas 0,1 — meilleur MAE de validation sur la grille) | **6,12** | **9,04** | 3,08 | **60,6 %** |
| RandomForest (comparaison, 60 arbres) | 6,20 | 9,21 | 3,18 | 59,5 % |
| Ligne de base distance ÷ vitesse | 11,13 | 24,81 | 3,09 | 58,4 % |

**MAE modèle = 0,55 × ligne de base** (objectif du plan ≤ 0,85 ×) ✅.

| Tranche | GBT | Ligne de base |
|---|---|---|
| 0–5 NM | 1,41 | **0,50** |
| 5–10 NM | **5,67** | 21,62 |
| 10–20 NM | **9,62** | 10,81 |
| 20–40 NM | **5,09** | 8,03 |
| Cargo | **6,37** | 12,67 |
| Pétrolier | 4,69 | **2,46** |

![Histogramme des erreurs](ml/error_histogram.png) ![Importance des variables](ml/feature_importance.png)

### Analyse
- Le gain est dans les **grosses erreurs** (RMSE 9 contre 25 min, médianes égales) : la ligne de base se trompe quand le navire
  ralentit, change de cap ou contourne la pointe ; le modèle apprend ces comportements.
- Variable dominante : l'ETA naïf (65 %), puis la distance (13 %) et le tirant d'eau (7 %) — le modèle **corrige** la physique.
- **Faiblesses** : à moins de 5 NM et pour les pétroliers, la ligne de base est meilleure (30 franchissements seulement ; peu
  d'exemples proches et de pétroliers). Piste : **modèle hybride** (physique < 5 NM, modèle au-delà) et plus d'historique
  (journée complète / 7 jours DMA sur la machine de test).
- **Limite** : petit échantillon (30 franchissements, 8 h) → résultats à confirmer sur 7 jours ; modèle Gibraltar à réentraîner
  quand l'enregistreur aura accumulé des franchissements de G1 (5 actuellement).

### MLOps (T6.4)
- MLflow (backend SQLite sur le volume lakehouse en attendant le serveur PostgreSQL de WP7) : paramètres, métriques (modèle,
  ligne de base, RF), artefacts (histogramme, importances, modèle), version Delta du jeu d'entraînement, SHA git (`uncommitted`).
- Registre `straitwatch_eta` : **v1 `champion`**, **v2 `challenger`** (2ᵉ run, même MAE → **non promu**, il fallait ≤ 0,95 × 6,12).
- `models:/straitwatch_eta@champion` rechargé **dans un processus neuf** → 4 836 prédictions, **MAE identique (6,1185)** →
  `gold.eta_predictions`.
