# Analyse d'impact simplifiée (DPIA-lite) — StraitWatch

Pourquoi une analyse : traitement à grande échelle de **données de localisation**, en continu, avec croisement de
sources (AIS + escales). Il présente deux critères du CEPD : surveillance systématique et croisement de données.

## 1. Description
Voir le [registre](ropa.md). Flux : `src` → Kafka → Bronze (brut) → Silver (pseudonymisé, contrôlé) → Gold (agrégats et
événements) → Superset / Grafana. Lineage : [lineage.md](lineage.md).

## 2. Nécessité et proportionnalité
| Principe | Mesure |
|---|---|
| Minimisation | Le MMSI en clair n'existe qu'en Bronze (30 j) et dans le coffre. Silver et Gold n'ont que des jetons. Les contacts port-ops sont supprimés en Silver. |
| Limitation de la conservation | [politique de conservation](retention_policy.md), appliquée par le DAG `straitwatch_governance_daily` |
| Exactitude | contrôles Great Expectations bloquants, quarantaine motivée, réconciliation vitesse vs batch |
| Droits | accès : `gold.v_subject_access` ; effacement : [runbook](erasure_runbook.md), vérifié automatiquement (`verify_erasure`) |
| Agrégation | les tableaux de bord métier montrent des agrégats. Les jetons apparaissent seulement dans les vues anomalies et ETA, réservées à `analyst`. |

## 3. Risques et mesures
| Risque | Vraisemblance | Gravité | Mesures | Risque résiduel |
|---|---|---|---|---|
| **Ré-identification** d'un plaisancier par son jeton (le MMSI est public, donc un attaquant qui a le pepper recalcule le jeton) | moyenne | importante | pepper en secret Docker, jamais journalisé ; coffre restreint au DPO ; pas de MMSI après Bronze | faible |
| **Suivi de déplacements** d'une personne à partir des positions pseudonymes | moyenne | importante | accès aux positions limité à `analyst` (Gold + Silver pseudonymisé) ; `viewer` ne voit que des agrégats ; Bronze et quarantaine refusés en SQL Lab | moyen. Une trajectoire reste identifiable par recoupement avec une observation directe ; c'est inhérent à l'AIS. |
| **Petits groupes** dans les agrégats (un seul navire de pêche dans une zone et une heure) | faible | modérée | agrégats horaires par zone et type ; seuil minimal à appliquer aux tableaux exposés au public (plan B11 : `HAVING vessels >= 5`) | faible ; seuil non appliqué aux tableaux internes |
| **Fuite des contacts** port-ops | faible | importante | supprimés en Silver ; Bronze CDC limité à 30 j et à `data_engineer` | faible |
| **Effacement incomplet** | moyenne | importante | périmètre dérivé du registre (13 tables à jeton), Bronze CDC par MMSI, `serving`, coffre, source ; `verify_erasure` fait échouer le DAG s'il reste une ligne ; balayage des événements CDC tardifs | faible. Copies résiduelles temporaires : Kafka 7 j, statistiques des journaux Delta 30 j, états RocksDB du streaming. |
| **Données continues après effacement** : le navire continue d'émettre | élevée | modérée | l'effacement porte sur l'historique. Une liste d'opposition filtrant le jeton à l'entrée de Silver est **à implémenter** (P2). | moyen, documenté |
| **Accès non autorisé** au SQL du lakehouse (Thrift sans authentification) | faible | importante | port sur le réseau interne `bi` uniquement ; contrôle d'accès par table dans Superset | moyen hors démonstration : LDAP/Kerberos + Ranger en production |
| **Perte ou corruption** (USB, crash de la VM) | moyenne | modérée | Delta ACID, checkpoints, rejeu depuis Bronze et Kafka, contrôle d'intégrité `silver_report` | faible |

## 4. Conclusion
Risque résiduel **acceptable pour un prototype académique**, à condition que les points « moyen » soient traités avant
toute mise en production : liste d'opposition, authentification du Thrift Server, comptes de service Spark aux droits
réduits, ACL Kafka.
