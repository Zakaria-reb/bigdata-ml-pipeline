# Pipeline Machine Learning Big Data : Zeppelin, Spark SQL, Hive et HDFS

**Mini-projet 2 : Archi & Infra Big Data** (ENSA El Jadida, cycle ingénieur 2ITE)

**Réalisé par : Zakaria Rebbah et Amina Saoud**

Ce dépôt contient un pipeline complet de Machine Learning déployé sur une pile Big Data conteneurisée (Docker). Le pipeline prédit la résiliation de clients d'un opérateur télécom (*churn*) à partir du dataset **Telco Customer Churn**. Il couvre le stockage distribué (HDFS), la gestion des tables (Hive), le traitement et l'entraînement (Spark SQL et Spark ML), le pilotage et la visualisation (Apache Zeppelin) ainsi que l'enregistrement des métriques dans Hive.

---

## Sommaire

1. [Objectif](#1-objectif)
2. [Architecture](#2-architecture)
3. [Technologies et versions](#3-technologies-et-versions)
4. [Dataset](#4-dataset)
5. [Structure du dépôt](#5-structure-du-dépôt)
6. [Prérequis](#6-prérequis)
7. [Installation et exécution](#7-installation-et-exécution)
8. [Les notebooks Zeppelin](#8-les-notebooks-zeppelin)
9. [Résultats](#9-résultats)
10. [Choix techniques](#10-choix-techniques)
11. [Difficultés rencontrées et solutions](#11-difficultés-rencontrées-et-solutions)
12. [Limites](#12-limites)
13. [Livrables et références](#13-livrables-et-références)

---

## 1. Objectif

Construire, entraîner, comparer et suivre plusieurs modèles de Machine Learning avec l'écosystème Hadoop et Spark :

- importer un dataset dans Hive et le lire depuis Spark SQL ;
- explorer, nettoyer et prétraiter les données ;
- entraîner plusieurs modèles Spark ML et comparer leurs performances ;
- visualiser les résultats dans Zeppelin tout au long du pipeline ;
- enregistrer les métriques des modèles dans une table Hive.

## 2. Architecture

```mermaid
flowchart LR
    A[CSV Telco] --> B[HDFS<br/>/data/telco/raw]
    B --> C[Hive<br/>customers_raw]
    C --> D[Spark SQL<br/>nettoyage]
    D --> E[Hive Parquet<br/>customers_clean]
    E --> F[Spark ML<br/>4 modèles]
    F --> G[Hive Parquet<br/>model_metrics]
    Z[Apache Zeppelin] -.pilote et visualise.-> D
    Z -.-> F
    Z -.-> G
```

| Composant | Rôle |
|---|---|
| **HDFS** | Stockage distribué des fichiers (données brutes et entrepôt Hive) |
| **Hive Metastore** | Catalogue des bases et des tables |
| **HiveServer2** | Accès SQL aux tables Hive (création des tables, contrôles avec Beeline) |
| **Spark (SQL et ML)** | Lecture des tables, nettoyage, entraînement et évaluation des modèles |
| **Zeppelin** | Notebooks interactifs : exécution du code et visualisations |

Tous les services tournent dans des conteneurs sur un réseau Docker commun (`bigdata-ml-net`). Spark s'exécute en mode local (`local[*]`) dans le conteneur Zeppelin.

## 3. Technologies et versions

| Technologie | Version / image |
|---|---|
| Docker Desktop (WSL2) | Windows |
| Hadoop / HDFS | image `apache/hadoop:3` (1 NameNode, 1 DataNode, réplication 1) |
| Hive (Metastore et HiveServer2) | `apache/hive:3.1.3` (metastore sur Derby) |
| Spark | 3.5.3 (binaire `spark-3.5.3-bin-hadoop3`, monté dans Zeppelin) |
| Apache Zeppelin | `apache/zeppelin:0.12.0` |
| Format de stockage | Parquet (tables nettoyées et métriques), CSV (données brutes) |

## 4. Dataset

**Telco Customer Churn (IBM)** : 7043 clients, 21 colonnes. Classification binaire : le client a-t-il résilié son abonnement (`Churn`) ?

| Groupe | Variables | Signification |
|---|---|---|
| Identifiant | `customerID` | Identifiant unique (écarté des modèles) |
| Profil | `gender`, `SeniorCitizen`, `Partner`, `Dependents` | Genre, client senior, en couple, personnes à charge |
| Ancienneté | `tenure` | Nombre de mois depuis l'abonnement (0 à 72) |
| Téléphonie | `PhoneService`, `MultipleLines` | Abonnement téléphone, plusieurs lignes |
| Internet | `InternetService`, `OnlineSecurity`, `OnlineBackup`, `DeviceProtection`, `TechSupport`, `StreamingTV`, `StreamingMovies` | Type de connexion et options souscrites |
| Contrat et paiement | `Contract`, `PaperlessBilling`, `PaymentMethod` | Type de contrat, facture dématérialisée, mode de paiement |
| Facturation | `MonthlyCharges`, `TotalCharges` | Montant mensuel, montant cumulé |
| Cible | `Churn` | A résilié (Yes) ou non (No) ; devient `label` (1.0 / 0.0) dans la table nettoyée |

Le dataset contient environ **26,5 % de résiliations** (1869 sur 7043) : les classes sont déséquilibrées. Les modèles utilisent **15 variables catégorielles** et **4 variables numériques** (`seniorcitizen`, `tenure`, `monthlycharges`, `totalcharges`).

Le fichier n'est pas versionné dans ce dépôt. Voir la section d'installation pour le télécharger.

### Tables Hive (base `telco_db`)

| Table | Format | Contenu |
|---|---|---|
| `customers_raw` | CSV (table externe), colonnes en texte | Données brutes, fidèles à la source |
| `customers_clean` | Parquet | Données typées, sans valeur manquante, avec `label` |
| `model_metrics` | Parquet | Métriques de chaque modèle, avec horodatage `run_ts` |

## 5. Structure du dépôt

```
bigdata-ml-pipeline/
├── README.md
├── docker-compose.yml          # HDFS, Hive, Zeppelin
├── .gitignore
├── config/
│   ├── hadoop.env              # configuration HDFS
│   └── hive-site.xml           # configuration Hive (metastore, entrepôt sur HDFS)
├── hive/
│   ├── 01_create_database.sql
│   ├── 02_create_raw_table.sql
│   ├── 03_create_clean_table.sql
│   └── 04_create_metrics_table.sql
├── notebooks/                  # notebooks Zeppelin exportés (.zpln)
│   ├── 01_Environment_Setup
│   ├── 02_Data_Exploration
│   ├── 03_Data_Preprocessing
│   ├── 04_Model_Training
│   └── 05_Results_Visualization
├── scripts/
│   └── setup.ps1               # démarrage reproductible (PowerShell)
├── data/                       # CSV non versionné
├── tools/                      # Spark téléchargé, non versionné
└── docs/
    └── screenshots/            # captures d'installation et de résultats
```

## 6. Prérequis

- Windows avec **Docker Desktop** (moteur WSL2 activé) ;
- **8 Go de RAM** recommandés, dont au moins 6 Go alloués à Docker ;
- environ **10 Go** d'espace libre sur le disque où Docker stocke ses images ;
- PowerShell (les commandes ci-dessous sont écrites pour PowerShell).

Vérification :

```powershell
docker --version
docker compose version
wsl -l -v
docker info
```

## 7. Installation et exécution

### 7.1 Cloner le dépôt

```powershell
git clone https://github.com/Zakaria-reb/bigdata-ml-pipeline.git
cd bigdata-ml-pipeline
mkdir tools, data -Force
```

### 7.2 Télécharger Spark et le dataset

```powershell
curl.exe -L -o tools\spark.tgz https://archive.apache.org/dist/spark/spark-3.5.3/spark-3.5.3-bin-hadoop3.tgz
tar -xzf tools\spark.tgz -C tools
Remove-Item tools\spark.tgz

curl.exe -L -o data\Telco-Customer-Churn.csv https://raw.githubusercontent.com/IBM/telco-customer-churn-on-icp4d/master/data/Telco-Customer-Churn.csv
```

Si le lien du dataset ne répond pas, téléchargez-le depuis Kaggle (*Telco Customer Churn*) et nommez le fichier `data\Telco-Customer-Churn.csv`.

Contrôle : `(Get-Content data\Telco-Customer-Churn.csv).Count` doit renvoyer **7044** (en-tête et 7043 clients).

### 7.3 Démarrer HDFS

```powershell
docker compose up -d namenode datanode
docker exec namenode hdfs dfsadmin -report
```

Le rapport doit indiquer **1 datanode actif**. Puis :

```powershell
docker exec namenode hdfs dfs -mkdir -p /user/hive/warehouse /data/telco/raw
docker exec namenode hdfs dfs -put -f /data/Telco-Customer-Churn.csv /data/telco/raw/
```

### 7.4 Initialiser le metastore Hive (une seule fois)

```powershell
docker compose run --rm --no-deps --entrypoint /opt/hive/bin/schematool metastore -dbType derby -initSchema
```

La sortie doit se terminer par `schemaTool completed`. À ne refaire que si le volume `metastore-db` est supprimé.

### 7.5 Démarrer Hive

```powershell
docker compose up -d metastore hiveserver2
```

HiveServer2 met 1 à 3 minutes à démarrer. Attente avec limite de temps :

```powershell
docker exec hiveserver2 bash -c "for i in 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18; do (echo > /dev/tcp/localhost/10000) 2>/dev/null && echo HS2 PRET && break; sleep 10; done"
```

### 7.6 Créer la base et les tables

```powershell
docker exec hiveserver2 beeline -u "jdbc:hive2://localhost:10000/" -f /opt/scripts/hive/01_create_database.sql
docker exec hiveserver2 beeline -u "jdbc:hive2://localhost:10000/" -f /opt/scripts/hive/02_create_raw_table.sql
docker exec hiveserver2 beeline -u "jdbc:hive2://localhost:10000/" -f /opt/scripts/hive/03_create_clean_table.sql
docker exec hiveserver2 beeline -u "jdbc:hive2://localhost:10000/" -f /opt/scripts/hive/04_create_metrics_table.sql
```

Contrôle :

```powershell
docker exec hiveserver2 beeline -u "jdbc:hive2://localhost:10000/" -e "SHOW TABLES IN telco_db; SELECT customerID, tenure, Churn FROM telco_db.customers_raw LIMIT 3;"
```

Les trois tables (`customers_clean`, `customers_raw`, `model_metrics`) et trois clients doivent apparaître.

> Les étapes 7.3 à 7.6 sont automatisées par `scripts/setup.ps1`, à utiliser **après** l'initialisation du metastore (7.4).

### 7.7 Démarrer Zeppelin et configurer l'interpréteur Spark

```powershell
docker compose up -d zeppelin
```

Ouvrir **http://localhost:8081**, puis **Interpreter**, `spark`, **edit**, et ajouter ou modifier les propriétés suivantes avant de sauvegarder :

| Propriété | Valeur |
|---|---|
| `spark.master` | `local[*]` |
| `spark.driver.memory` | `2g` |
| `spark.sql.catalogImplementation` | `hive` |
| `spark.hadoop.hive.metastore.uris` | `thrift://metastore:9083` |
| `spark.hadoop.fs.defaultFS` | `hdfs://namenode:8020` |
| `spark.sql.warehouse.dir` | `hdfs://namenode:8020/user/hive/warehouse` |
| `zeppelin.pyspark.python` | `python3` |

La propriété `spark.sql.warehouse.dir` est essentielle : sans elle, Spark écrirait ses tables dans le disque du conteneur Zeppelin et non dans HDFS.

### 7.8 Exécuter les notebooks

Exécuter dans l'ordre les notebooks 01 à 05 (voir la section suivante). Le premier paragraphe lancé démarre l'interpréteur Spark et peut prendre 1 à 3 minutes.

### 7.9 Utilisation quotidienne

| Action | Commande |
|---|---|
| Arrêter l'environnement | `docker compose stop` |
| Reprendre | `docker compose up -d` (puis attendre HiveServer2) |
| Interface HDFS | http://localhost:9870 |
| Interface Spark (pendant un calcul) | http://localhost:4040 |

> N'utilisez pas `docker compose down` en cours de projet : les conteneurs HDFS seraient supprimés avec leurs données. Les tables se reconstruisent avec `setup.ps1` puis les notebooks 03 et 04.

## 8. Les notebooks Zeppelin

| Notebook | Contenu | Résultat |
|---|---|---|
| **01_Environment_Setup** | Version de Spark, liste des tables de `telco_db`, comptage de `customers_raw` | Spark 3.5.3, trois tables visibles, Spark et Hive communiquent |
| **02_Data_Exploration** | Comptages, doublons, valeurs vides, répartition de la cible, résiliations par contrat et par ancienneté | 7043 clients, 0 doublon, 11 valeurs vides dans `TotalCharges`, 26,5 % de résiliations |
| **03_Data_Preprocessing** | Typage des colonnes, imputation de `TotalCharges`, création de `label`, écriture dans `customers_clean`, contrôle qualité | 7043 lignes, 0 valeur nulle, table Parquet prête pour le ML |
| **04_Model_Training** | Encodage, assemblage et normalisation, découpage 80 / 20, entraînement de 4 modèles, calcul des métriques, enregistrement dans `model_metrics` | Tableau comparatif et 4 lignes dans Hive |
| **05_Results_Visualization** | Lecture de `model_metrics` et visualisations | Comparaison graphique des modèles et synthèse du meilleur modèle |

### Exploration : principaux constats

| Constat | Valeur |
|---|---|
| Résiliations parmi les contrats mensuels | 42,7 % (1655 sur 3875) |
| Résiliations parmi les contrats d'un an | 11,3 % |
| Résiliations parmi les contrats de deux ans | 2,8 % |
| Résiliations parmi les clients de moins de 12 mois d'ancienneté | 48,3 % |
| Résiliations parmi les clients de 48 mois ou plus | 9,6 % |

### Prétraitement

- Suppression de la ligne d'en-tête éventuellement lue comme une donnée et des doublons sur `customerID`.
- Conversion de `SeniorCitizen` et `tenure` en entier, de `MonthlyCharges` et `TotalCharges` en double.
- Les **11 valeurs vides de `TotalCharges`** sont remplacées par 0 : elles correspondent toutes à des clients avec `tenure = 0` (nouveaux clients, rien n'a encore été facturé), ce qui a été vérifié (11 sur 11).
- Création de `label` : Yes devient 1.0, No devient 0.0.

### Modélisation

- Encodage des 15 variables catégorielles (`StringIndexer` puis `OneHotEncoder`), assemblage avec les 4 variables numériques (`VectorAssembler`).
- Normalisation (`StandardScaler`), utilisée pour la régression logistique, sensible aux échelles.
- Découpage 80 / 20 avec la graine 42 : **5698 clients pour l'entraînement, 1345 pour le test**. Les transformations sont ajustées sur le jeu d'entraînement uniquement.
- Modèles : régression logistique, arbre de décision (profondeur 5), forêt aléatoire (100 arbres), GBT (50 itérations).
- Métriques : accuracy, puis précision, rappel et F1 sur la **classe « Churn »**, AUC et temps d'entraînement. L'AUC est calculé sur la colonne `probability`, valable pour tous les modèles.

## 9. Résultats

Jeu de test de 1345 clients, exécution locale.

| Modèle | Accuracy | Précision (Churn) | Rappel (Churn) | F1 (Churn) | AUC | Temps (s) |
|---|---|---|---|---|---|---|
| **Régression logistique** | **0,807** | 0,686 | 0,550 | **0,611** | **0,843** | 4,2 |
| Arbre de décision | 0,788 | 0,629 | **0,556** | 0,590 | 0,807 | **1,0** |
| Forêt aléatoire | 0,787 | **0,713** | 0,377 | 0,493 | 0,834 | 2,7 |
| GBT | 0,797 | 0,670 | 0,512 | 0,581 | 0,841 | 40,5 |

Ces métriques sont enregistrées dans la table Hive `telco_db.model_metrics` et se consultent avec :

```powershell
docker exec hiveserver2 beeline -u "jdbc:hive2://localhost:10000/" -e "SELECT model_name, accuracy, f1_churn, auc FROM telco_db.model_metrics;"
```

### Lecture des résultats

- La **régression logistique** obtient le meilleur F1, le meilleur AUC et la meilleure accuracy, avec un temps d'entraînement faible. L'écart avec le GBT et l'arbre de décision reste modeste : il repose sur un seul découpage et doit être interprété avec prudence.
- La **forêt aléatoire** a la meilleure précision mais le plus faible rappel : elle ne détecte que **37,7 %** des clients qui résilient. Cela illustre pourquoi l'accuracy seule est trompeuse avec des classes déséquilibrées.
- L'**arbre de décision** a le meilleur rappel (0,556) et l'entraînement le plus rapide.
- Le **GBT** est environ dix fois plus lent que les autres pour une performance proche de la régression logistique : le gain ne justifie pas le coût sur un dataset de cette taille.

## 10. Choix techniques

**Pourquoi Parquet ?** Format colonnaire : seules les colonnes utiles sont lues, la compression est efficace et l'intégration est native avec Spark et Hive. Avro, orienté lignes, convient mieux à l'échange et à l'écriture qu'à l'analyse. ORC est une alternative valable, mais Parquet est le choix le plus naturel avec Spark. Les données brutes restent en CSV pour conserver une trace fidèle de la source.

**Pourquoi une table brute entièrement en texte ?** Toutes les colonnes de `customers_raw` sont en `STRING` : l'import ne perd rien, et le typage est fait explicitement lors du nettoyage.

**Pourquoi Hive 3.1.3 ?** Version proche du client Hive intégré à Spark 3.5, ce qui limite les risques d'incompatibilité avec le metastore.

**Pourquoi des tables Hive créées par scripts SQL ?** Hive et Spark partagent ainsi le même schéma, et le dépôt est reproductible.

**Permissions HDFS désactivées** (`dfs.permissions.enabled=false`) : choix de laboratoire pour éviter les erreurs de droits entre Hive, Spark et HDFS. À ne pas reproduire en production.

## 11. Difficultés rencontrées et solutions

| Problème | Cause | Solution |
|---|---|---|
| Metastore : `Version information not found in metastore` | Base Derby vide, schéma jamais initialisé, et base perdue à chaque recréation du conteneur | Base Derby placée dans un volume Docker nommé, schéma initialisé une seule fois avec `schematool`, puis démarrage avec `IS_RESUME=true` |
| HiveServer2 : `Unrecognized option: --hiveconf` | `SERVICE_OPTS` est injecté dans les options de la JVM, qui n'accepte pas `--hiveconf` | Configuration déplacée dans `hive-site.xml` |
| HiveServer2 : port 10000 jamais ouvert | Nom du réseau Docker contenant un underscore (`bigdata-ml_default`), refusé par Java dans une URI (`thrift://metastore.bigdata-ml_default:9083`) | Réseau renommé `bigdata-ml-net` |
| Scripts SQL introuvables dans le conteneur | Dossier `hive/` non monté dans HiveServer2 | Ajout du volume `./hive:/opt/scripts/hive:ro` |
| Tables Spark écrites hors de HDFS | Spark utilise `spark.sql.warehouse.dir`, et non la configuration d'entrepôt de Hive | Propriété `spark.sql.warehouse.dir` définie dans l'interpréteur Spark de Zeppelin |
| `VectorAssembler` : colonnes introuvables | Hive met les noms de colonnes en minuscules | Noms en minuscules dans le code de modélisation |
| AUC de l'arbre de décision anormal (0,56) | `rawPrediction` d'un arbre contient des comptages par feuille, pas un score continu | AUC calculé sur la colonne `probability` pour tous les modèles (0,807 après correction) |
| Conteneur arrêté avec le code 137 | Manque de mémoire disponible | Diagnostic de la mémoire allouée à Docker et lancement progressif des services |

## 12. Limites

- Le dataset (7043 lignes) est modeste pour du Big Data : le projet valide l'architecture et le pipeline, pas la montée en charge.
- Spark s'exécute en mode local, avec un seul DataNode HDFS (réplication 1) : les temps d'exécution donnent un ordre de grandeur sur une machine personnelle, pas une mesure de performance d'un cluster.
- Une seule évaluation sur un découpage 80 / 20 (1345 clients de test) : pas de validation croisée, donc les écarts entre modèles proches sont à nuancer.
- Seuil de décision par défaut (0,5) : le rappel sur la classe « Churn » reste modéré (0,38 à 0,56). Le rééquilibrage des classes (poids) ou l'ajustement du seuil constituent des pistes d'amélioration.
- Pas d'optimisation d'hyperparamètres.

## 13. Livrables et références

| Livrable | Emplacement |
|---|---|
| Captures des installations et configurations | `docs/screenshots/` |
| Code, configurations, instructions | Ce dépôt |
| Vidéo de démonstration (10 minutes maximum) | À ajouter |
| Rapport sous forme de tutoriel | À ajouter |
| Références | Liste ci-dessous |

### Références

- Apache Hadoop, documentation et images Docker : https://hadoop.apache.org/
- Apache Hive, démarrage avec Docker : https://hive.apache.org/development/quickstart
- Apache Spark, documentation (Spark SQL, MLlib, Hive Tables) : https://spark.apache.org/docs/3.5.3/
- Apache Zeppelin, interpréteur Spark : https://zeppelin.apache.org/docs/0.12.0/interpreter/spark.html
- Dataset : IBM, *Telco Customer Churn* (exemple de données IBM, également disponible sur Kaggle)

---

**Auteurs : Zakaria Rebbah et Amina Saoud**
