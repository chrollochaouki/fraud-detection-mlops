# Rapport : Détection de fraude bancaire en temps réel

## 1. Architecture

Un générateur produit des transactions bancaires simulées (2 % de fraudes, graine fixe). Elles passent par **Kafka**, sont lues par **Spark Structured Streaming** en micro-batchs de 5 secondes, notées par le modèle **MLflow** taggé `@production`, puis écrites dans **MySQL**. **Grafana** affiche le débit, les fraudes détectées, les alertes et le rappel en direct. **Airflow** orchestre la surveillance de dérive (**Evidently**) et le réentraînement. Les données sont versionnées avec **DVC** et validées avec **Pandera** ; la CI (GitHub Actions) exécute les tests, la validation des données et le quality gate.

## 2. Choix de la métrique et du seuil

**Métrique principale : le rappel (recall)**, c'est-à-dire la part des vraies fraudes que le modèle détecte.

- Les classes sont très déséquilibrées (2 % de fraudes). L'**accuracy** est trompeuse : un modèle qui ne prédit jamais « fraude » aurait 98 % d'accuracy tout en étant inutile.
- Pour une banque, **rater une fraude coûte plus cher** qu'une fausse alerte : on maximise donc le rappel.
- La **précision** est suivie comme métrique secondaire : trop de fausses alertes surchargent les analystes et gênent les clients.

**Seuil du quality gate : rappel ≥ 0,80** sur un jeu de test stratifié (20 % des données). Un modèle en dessous n'est pas promu `@production` et l'ancien reste en service. En CI, `train.py` échoue avec un code d'erreur si le seuil n'est pas atteint.

| Version | Données d'entraînement | Rappel (test) | Précision (test) | Décision |
|---|---|---|---|---|
| v1 | `data/transactions.csv` (20 000 lignes) | 0,95 | 0,99 | promue `@production` |
| v2 | `data/retrain.csv` (5 000 récentes + 5 000 historiques) | ≥ 0,80 | 0,83 | promue `@production` |

Modèle : Random Forest (100 arbres, `class_weight="balanced"` pour compenser le déséquilibre), seuil de décision par défaut à 0,5 sur la probabilité de fraude.

## 3. Dérive observée

**Dérive simulée** (mode « dérive » du générateur) : les fraudeurs s'adaptent. Montants plus faibles, transactions en journée au lieu de la nuit, à 15-60 km du domicile au lieu de très loin. En parallèle, les prix augmentent de 30 % pour tous les clients.

**Détection** : Evidently (`DataDriftPreset`) compare les 2 000 dernières transactions en production à la distribution d'entraînement. L'alerte se déclenche si **au moins 1 variable sur 4** dérive. Le seuil par défaut d'Evidently (50 % des colonnes) est trop permissif ici : les fraudes ne représentent que 2 % des lignes, donc leur changement de comportement ne déplace pas seul la distribution globale. C'est la variable `amount` (hausse des prix) qui déclenche l'alerte.

**Impact mesuré** sur le flux réel (requête sur la table `predictions`) :

| Phase | Modèle | Rappel en direct |
|---|---|---|
| Trafic normal (3 000 transactions) | v1 | **88 %** |
| Trafic en dérive (5 000 transactions) | v1 | **36 %** |

Le modèle v1 ne reconnaît plus les nouveaux fraudeurs : il rate près de deux fraudes sur trois.

## 4. Réaction du système

1. Le DAG Airflow `drift_monitoring` (horaire) exécute `check_drift` : Evidently signale une dérive.
2. La tâche `decide` (branchement) oriente vers `retrain` au lieu de `no_drift`.
3. `retrain.py` construit un nouveau jeu : les 5 000 dernières transactions de production (avec leur vrai label) + 5 000 transactions historiques, pour ne pas oublier les anciens schémas de fraude. Les données sont validées par Pandera.
4. `train.py` entraîne et enregistre le modèle dans MLflow. Le quality gate est passé : **v2 devient `@production`**.
5. Le job Spark vérifie l'alias à chaque micro-batch et **recharge v2 sans redémarrage**.

| Phase | Modèle | Rappel en direct |
|---|---|---|
| Trafic en dérive, après réentraînement | v2 | **76 %** |

Le rappel en direct passe de **36 % à 76 %** (×2,1). Le DAG `scheduled_retraining` (hebdomadaire) réentraîne aussi le modèle de façon planifiée, comme filet de sécurité.

## 5. Limites et améliorations

- **76 % reste sous l'objectif de 80 %** : v2 n'a été entraîné que sur environ 2 minutes de trafic en dérive (≈ 100 fraudes). Plus de données récentes, un réentraînement plus fréquent ou un ajustement du seuil de décision amélioreraient le résultat.
- **Dérive de concept** : Evidently détecte une dérive des variables (`amount`), pas directement le changement de comportement des fraudeurs. Une alerte complémentaire sur la **baisse du rappel en direct** (déjà affiché dans Grafana) serait plus directe.
- **Labels immédiats** : dans la simulation, le vrai label est connu tout de suite ; en réalité, une fraude est confirmée plusieurs jours après, ce qui retarde le réentraînement.
- **Environnement de développement** : MLflow sur SQLite, Airflow en mode `standalone`, Spark en mode local. En production : serveur MLflow, Airflow sur Kubernetes, cluster Spark.
