# ADR-008 — Développer le modèle ETA sur l'archive danoise, puis le réentraîner sur Gibraltar

- Date : 18/11/2026
- Statut : accepté (option 3 validée par l'utilisatrice)

## Contexte
Le label du modèle P1 (« minutes avant de franchir la porte ») exige des franchissements observés. À Gibraltar, les récepteurs
aisstream sont côtiers : très peu de positions au centre du détroit → **5 franchissements de G1** en une journée d'historique
(et l'enregistreur ne tourne que lorsque le PC de dev est allumé). Risques R3 / R10 du plan ; le plan prévoit un jeu « Plan B »
pour la partie ML uniquement (§4.3).

## Décision
- Le **même code** (`transforms/features.py`, `ml/build_training_set.py`, `ml/train_eta.py`) est paramétré par région (`config/ml.yaml`).
- Développement, validation et premier modèle **sur l'archive DMA** (couverture dense) ; la porte danoise est choisie par l'EDA
  (`notebooks/01_eda.ipynb` : méridien × fenêtre de latitude le plus traversé).
- **Réentraînement sur Gibraltar** dès que l'historique enregistré contient assez de franchissements (le DAG ML de WP7 le fait
  automatiquement ; la promotion `champion` reste conditionnée au gain de MAE).

## Conséquences
- Le rapport présente honnêtement : modèle et métriques sur la région danoise ; pipeline identique et prêt pour Gibraltar ;
  limite = faible couverture mi-détroit à Gibraltar.
- Sur la machine de dev, l'archive DMA n'est traitée en Silver que sur 8 heures (tranches d'une heure, ADR-006) ;
  la journée complète sur la machine de test.
