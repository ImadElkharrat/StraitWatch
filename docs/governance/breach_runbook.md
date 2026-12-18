# Runbook : violation de données (art. 33 et 34)

Délai : **72 heures** après la prise de connaissance pour notifier l'autorité, si la violation présente un risque pour
les personnes. Autorité : la CNIL dans l'UE, la **CNDP** au Maroc (loi 09-08). Notification des personnes si le risque
est élevé.

## 1. Détecter et qualifier (H+0 à H+4)
| Signal | Source |
|---|---|
| connexion ou requête anormale | journaux Superset (`logs`), Grafana, Airflow ; `pg_stat_activity` |
| secret exposé (commit, capture d'écran) | `git grep`, hook pre-commit, revue |
| export massif depuis SQL Lab | journal des requêtes SQL Lab (`query`) |
| perte du disque externe | inventaire du matériel (le lakehouse est sur E:) |

Il faut qualifier trois choses :
- **Quelles données** : Bronze (MMSI et contacts en clair), coffre (identités), ou Silver/Gold (jetons seulement).
- **Combien de personnes** : `SELECT count(DISTINCT vessel_token) …`.
- **Le pepper est-il compromis ?** Si oui, tous les jetons deviennent ré-identifiables.

## 2. Contenir (H+0 à H+24)
1. **Révoquer** le compte en cause : `ALTER ROLE … NOLOGIN`, désactiver l'utilisateur Superset ou Grafana, changer son
   mot de passe dans `secrets/` puis lancer `python tools/rbac_setup.py`.
2. **Faire tourner les secrets exposés** : régénérer le fichier dans `secrets/`, puis recréer les services concernés.
   `make db-roles` pour les comptes PostgreSQL.
3. Si le **pepper** est compromis : générer un nouveau pepper ; **repseudonymiser** Silver et Gold en rejouant depuis
   Bronze (`silver_backfill`, puis le DAG principal) ; reconstruire le coffre ; détruire l'ancien pepper.
4. Isoler le réseau `bi` si l'accès venait des tableaux de bord : `docker network disconnect`.

## 3. Évaluer et notifier (avant H+72)
- Documenter : nature, catégories et nombre de personnes et d'enregistrements, conséquences probables, mesures prises.
- Notifier l'autorité si le risque n'est pas improbable. Une fuite limitée à Silver ou Gold (jetons), avec un pepper
  intact, présente un risque **faible** ; une fuite de Bronze ou du coffre présente un risque **élevé**.
- Informer les personnes concernées en cas de risque élevé (propriétaires de navires de plaisance ou de pêche).

## 4. Tirer les leçons (J+7)
- Analyse des causes et mise à jour de la [DPIA](dpia_lite.md) et de la [matrice d'accès](access_matrix.md).
- Relancer `python tools/security_tests.py` (43 tests) après correction, et archiver le résultat dans `docs/evidence/`.

## Registre des violations (à tenir même sans notification)
| Date | Découverte par | Nature | Données / personnes | Mesures | Notifiée (oui/non, date) |
|---|---|---|---|---|---|
| — | — | — | — | — | — |
