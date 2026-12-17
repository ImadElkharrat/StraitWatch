# ADR-010 — Catalogue, lineage et étiquettes PII « en code » (repli d'OpenMetadata)

- Date : 21/11/2026
- Statut : accepté

## Contexte
- T9.1 prévoit OpenMetadata 1.12. Son démarrage local exige **≥ 6 Gio de RAM et 4 vCPU** pour Docker.
- La machine de dev ne dispose que d'une VM Docker de **3,9 Gio**. La VM tombe déjà avec Airflow, MLflow et un driver Spark
  ensemble (ADR-009). Le plan autorise un repli après une enveloppe de 2 jours : Marquez/OpenLineage et un
  `docs/data_dictionary.md` généré.
- Marquez ajoute lui aussi 3 conteneurs (API, base, interface web). Il ne règle donc pas le problème de mémoire.

## Décision
1. **Le registre `src/straitwatch/common/tables.py` est la source unique.** Il définit, pour chaque table, le
   propriétaire, la description, le niveau PII (`none`, `pseudonymous`, `personal`) et les étiquettes de colonnes
   (`column_tags()` : `PII` / `Pseudonymous`).
2. **`governance/catalog_sync.py`** est une tâche du DAG de gouvernance. Elle écrit ces métadonnées **sur les tables
   Delta** : propriétés `straitwatch.*` et commentaires de colonnes `[PII]` / `[Pseudonymous]`. Tout moteur ou catalogue
   qui lit les tables les voit, y compris le Thrift Server, Superset et un futur OpenMetadata.
3. **Le lineage est décrit dans `config/lineage.yaml`** (job → entrées → sorties). Les arêtes de restitution sont
   ajoutées automatiquement : jeux Superset → graphiques → tableaux de bord, et tables `serving` → tableaux Grafana.
4. **`tools/gen_catalog.py`** génère `docs/data_dictionary.md`, `docs/governance/glossary.md`,
   `docs/governance/lineage.md` (Mermaid) et `lineage.json`. Il **échoue** si une table Gold n'a pas de propriétaire ou de
   description, si une table du registre manque au lineage (ou l'inverse), ou s'il n'existe aucun chemin de
   `kafka:ais.raw` à un graphique Superset.

## Conséquences
- Critères T9.1 couverts sans service supplémentaire : 100 % des tables Gold ont un propriétaire et une description ; un
  lineage relie `ais.raw` à un graphique Superset ; les étiquettes PII sont posées ; le glossaire couvre AIS, MMSI, SOG,
  COG, Gate, Transit et Congestion index.
- Il n'y a pas d'interface de recherche de catalogue. Le lineage est **déclaré**, pas capturé à l'exécution. Le test
  de cohérence avec le registre limite la dérive, mais une lecture ajoutée dans un job sans mise à jour du YAML ne serait
  pas détectée.
- Sur la machine de test, OpenMetadata peut être ajouté (projet Compose séparé, plan §6). Les métadonnées sont déjà sur
  les tables, et `lineage.json` contient les arêtes à pousser. Ce point est optionnel et **non vérifié**.
