# Matrice d'accès (T9.2), telle qu'implémentée

Implémentation :
- PostgreSQL : `infra/postgres/roles.sql` (`make db-roles`).
- Superset, Grafana, Airflow : `tools/rbac_setup.py`.
- Mots de passe : `secrets/user_<rôle>_password` (générés par `tools/make_secrets.py`, ignorés par git).

Les preuves sont dans [docs/evidence/security_tests.md](../evidence/security_tests.md) : `tools/security_tests.py` se
connecte **avec** chaque rôle et tente l'action ; 43 tests, tous réussis.

| Rôle | Superset | Grafana | SQL lakehouse (SQL Lab) | Coffre (`vault`) | Airflow | PostgreSQL `serving` |
|---|---|---|---|---|---|---|
| `viewer` | tableau **Trafic (vue direction)** uniquement (`DASHBOARD_RBAC`) ; pas de SQL Lab | dossier *Live* en lecture | — | — | aucun compte | aucun accès |
| `analyst` | 4 tableaux de bord + SQL Lab | *Live* en lecture + dossier *Analyst workspace* en édition | Gold + Silver pseudonymisé (`ais_position`, `ais_static`, `port_calls`, `vessel_registry`) ; **refusé** : `silver.ais_quarantine` (payload brut), Bronze | — | viewer (lecture) | `SELECT` sur `rt` |
| `data_engineer` | Alpha (administration des jeux) + SQL Lab | Admin de l'organisation | tout le lakehouse | — | admin | lecture/écriture `rt`, `ops` ; **pas le coffre** |
| `dpo_auditor` | tableau **Qualité et gouvernance** uniquement ; pas de SQL Lab | dossiers *Plateforme* et *Alertes* en lecture | — (via la vue d'accès, sous le compte du DPO) | **lecture** + `vault.subject_token(mmsi)` | viewer | `SELECT` sur `ops.erasure_audit`, `dq_results`, `reconciliation`, `alerts` |
| `svc_grafana_ro` | — | source de données | — | refusé | — | `SELECT` sur `rt`, `ops` |
| `svc_superset` | propriétaire de la base de métadonnées `superset` | — | — | — | — | aucun accès à `serving` |

## Mesures techniques associées
- **Secrets Docker** pour tous les mots de passe, le pepper et `SECRET_KEY` ; `.env` et `secrets/` sont ignorés par git.
- **Segmentation réseau** : Superset et Grafana sont uniquement sur `bi`, sans route vers Kafka ni `pg-ops` (vérifié :
  noms non résolus). Kafka, Spark et les bases sont sur `data` ; les sources et NiFi sur `ingest`.
- `REVOKE CONNECT ON DATABASE serving FROM PUBLIC` et `REVOKE ALL ON SCHEMA vault FROM PUBLIC`.
- La connexion Superset est en lecture seule (`allow_dml: false`). Les sous-requêtes ad hoc sont refusées par Superset.

## Limites (à connaître pour la soutenance)
- Le **Thrift Server n'authentifie pas** (NOSASL, utilisateur `hive`). Le contrôle d'accès SQL est fait **par Superset**
  (vérification table par table dans SQL Lab). Le port 10000 n'est joignable que sur le réseau interne `bi` et depuis
  `localhost`. En production, il faudrait LDAP ou Kerberos et des politiques Ranger, ou Unity Catalog.
- Airflow `SimpleAuthManager` ne connaît que des rôles globaux (`viewer`, `user`, `op`, `admin`). Le DPO lit **tous** les
  DAG, pas seulement celui de gouvernance. Le gestionnaire FAB avec permissions par DAG est une évolution possible.
- Les jobs Spark et Airflow écrivent `serving` avec le compte propriétaire `meta`. Un compte `svc_spark` aux droits
  réduits est prévu en P1.
- La P1 « Kafka SASL + ACL sur `ais.raw` » n'est pas faite. Kafka n'est joignable que sur le réseau `data`.
