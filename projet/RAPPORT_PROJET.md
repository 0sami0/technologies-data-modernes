# Rapport de Projet — Technologies Data Modernes
## Sujet 5 : Plateforme Lakehouse & Temps Réel « Match de Football »

**Auteur :** Sami Hilali (`shilali003@gmail.com`)  
**Formation :** Master 2 Data Engineering  
**Date :** Décembre 2026  

---

## 1. Contexte métier et objectifs

Un club de football souhaite analyser les performances physiques et tactiques de ses joueurs sur l'ensemble d'un match de 90 minutes (5 400 secondes), aussi bien **en direct** pendant la rencontre qu'**après-match** pour le débriefing du staff technique.

Les données mélangent deux natures distinctes :
* **Données de tracking GPS :** position `(x, y)` et vitesse instantanée de chacun des **22 joueurs** toutes les secondes (`118 800` lignes par match sur un terrain de `105 × 68 m`).
* **Événements de jeu :** passes, tirs, buts, tacles, interceptions et fautes (`1 600` actions par match avec coordonnées de départ/arrivée et *expected goals* `xG`).

L'objectif est de concevoir une plateforme de données **100 % open source**, reproductible via `docker compose up -d`, combinant :
1. Un **chemin batch (architecture Médaillon Bronze → Silver → Gold)** orchestré par Dagster, avec garanties ACID et *time travel* (Apache Iceberg) et contrôles de qualité bloquants (dbt + Soda Core).
2. Un **chemin temps réel** transporté par Apache Kafka et analysé en continu (consommateur micro-batch + Spark Structured Streaming).
3. Une **application interactive** avec Streamlit, `mplsoccer` et `scikit-learn`.

---

## 2. Architecture technique et justification des outils

![Architecture et lineage Dagster du projet](images/Screenshot_16.png)

| Outil | Couche | Problème résolu (justification) |
| :--- | :--- | :--- |
| **Docker Compose** | Infrastructure | Démarre l'ensemble de l'infrastructure (`MinIO`, `Iceberg REST`, `Spark`, `Kafka`) en une seule commande sans configuration manuelle. |
| **Python (`Faker`, `numpy`)** | Source & Ingestion | Génère de façon vectorisée et reproductible des trajectoires réalistes de 22 joueurs, des actions de jeu et des anomalies brutes volontaires. |
| **Apache Kafka (KRaft)** | Ingestion flux | Découple le producteur (rejeu du match `×1` à `×60`) des consommateurs, tout en garantissant l'ordre des positions par joueur grâce à la clé `player_id`. |
| **MinIO (API S3)** | Bronze & Warehouse | Stockage objet compatible S3 local, idéal pour conserver les fichiers bruts immuables partitionnés par `match_id` et héberger les tables Iceberg. |
| **Apache Spark + Iceberg** | Silver & Streaming | Nettoie et corrige les données massives, apporte les transactions ACID (`MERGE INTO`), le *time travel* et le calcul temps réel par fenêtres glissantes (`Structured Streaming`). |
| **dbt-core + DuckDB** | Gold | Modélise l'entrepôt en étoile en SQL modulaire, gère l'incrémental (`fct_tracking`), applique des contrats de schéma et génère documentation + lignage. |
| **Soda Core** | Qualité | Complète dbt avec des contrôles déclarables de production (bornes du terrain, vitesse max, volumétrie exacte) via SodaCL. |
| **Dagster** | Orchestration | Orchestre l'enchaînement orienté *assets* (`Bronze → Silver → dbt Gold → Soda`) avec planification et reprise ciblée. |
| **Streamlit + `mplsoccer` + `scikit-learn`** | Présentation & ML | Fournit une interface web interactive dédiée au football (terrain en direct, KDE heatmap, carte des tirs) et au clustering K-Means des profils physiques. |

---

## 3. Génération des données et ingestion (Bronze & Streaming)

### 3.1 Ingestion par lots (`src/ingest_foot.py`) — `FOO-01`
Le script génère un référentiel de **22 joueurs fictifs** (`Atlas FC` vs `Rif United`, postes `GK`, `DEF`, `MID`, `FWD`) et **2 matchs complets de 90 minutes** (`match_01` et `match_02`) :
* `118 800` positions par match (`237 600` lignes au total).
* `1 600` actions de jeu par match (`3 200` lignes).
* Injection volontaire d'anomalies en Bronze (~350 lignes par match hors terrain `x < 0` ou `x > 105`, `y < 0` ou `y > 68`, ou vitesse `> 40 km/h`) pour prouver l'utilité de la couche Silver.

![Buckets MinIO du projet](images/Screenshot_13.png)

![Couche Bronze MinIO — foot/](images/Screenshot_14.png)

### 3.2 Rejeu Kafka en direct (`src/producer_foot.py`, `src/consumer_foot.py`) — `FOO-02`
* Deux topics partitionnés (3 partitions chacun) : `foot-tracking` (clé `player_id`) et `foot-events`.
* Le producteur accepte un facteur d'accélération `--speed` réglable de `×1` (temps réel) à `×60` (1 minute de match par seconde).
* Le consommateur écrit des micro-lots Parquet dans `s3://bronze/foot/stream/` et met à jour l'état courant (`data/live/live_state.json`) avec validation manuelle des offsets après écriture (*at-least-once*).

### 3.3 Traitement temps réel Spark Structured Streaming (`spark/stream_rolling.py`) — `FOO-08`
Le job lit `foot-tracking` directement depuis Kafka (`kafka:29092`), applique un *watermark* d'une minute sur le temps d'événement et agrège sur des **fenêtres glissantes de 5 minutes** (pas d'1 minute) : distance parcourue (`m`), nombre de sprints (`> 25 km/h`) et vitesse maximale par joueur.

---

## 4. Couche Silver — Spark et Apache Iceberg (`FOO-03`)

Le script `spark/silver_iceberg.py` lit les fichiers bruts et construit les tables Iceberg `demo.foot_silver.tracking` et `demo.foot_silver.events` partitionnées par `match_id` :
* **Grain de `demo.foot_silver.tracking` :** **une ligne par joueur et par seconde (`match_id, player_id, second_ts`)**.
* **Règles de nettoyage :** dédoublonnage sur la clé composite, **correction (écrêtage)** des positions hors terrain dans `[0, 105] × [0, 68]` et des vitesses dans `[0, 40] km/h` (préservant exactement **22 joueurs par seconde**), calcul de `step_distance_m` et détection des sprints (`speed_kmh > 25`).
* **ACID & Time Travel :** exécution d'un `MERGE INTO` suivi d'une requête `VERSION AS OF <snapshot_id>`.

![Tables Iceberg Silver dans MinIO](images/Screenshot_15.png)

---

## 5. Couche Gold — Modèle en étoile et grain (`FOO-04`)

Le projet `dbt_foot/` transforme les données Silver dans DuckDB selon un schéma en étoile :

| Modèle | Matérialisation | Grain documenté |
| :--- | :--- | :--- |
| `stg_players`, `stg_tracking`, `stg_events` | Vue | Identique aux sources Silver (typage et clés). |
| `dim_players` *(contrat appliqué)* | Table | Un joueur (`player_id`). |
| `dim_matches` | Table | Un match (`match_id`). |
| `fct_tracking` | Incrémentale (`delete+insert`) | Un joueur à une seconde donnée (`match_id, player_id, second_ts`). |
| `fct_events` | Table | Une action de jeu (`event_id`). |
| `mart_player_stats` | Table | Un joueur sur un match (`match_id, player_id`) : distance (km), sprints, vitesse max/moy, passes, tirs, buts, `xG`. |
| `mart_team_stats` | Table | Une équipe sur un match (`match_id, team_id`). |
| `mart_zone_occupation` | Table | Temps passé par joueur et par zone du terrain (grille 6×4). |
| `mart_passing_sequences` | Table | Enchaînements de passes réussies entre coéquipiers (`from_player_id → to_player_id`). |

### Résultats mesurés (`mart_team_stats`)
* **`match_01` :** Atlas FC (`101,50 km`, `43` sprints, `64` tirs, `7` buts, `16,53 xG`) vs Rif United (`101,22 km`, `57` sprints, `51` tirs, `5` buts, `12,80 xG`).
* **`match_02` :** Atlas FC (`101,46 km`, `57` sprints, `40` tirs, `5` buts, `10,37 xG`) vs Rif United (`100,83 km`, `44` sprints, `38` tirs, `7` buts, `9,19 xG`).

---

## 6. Stratégie de qualité et résultats (`FOO-05`)

* **18 tests dbt (`dbt build` → `29/29 PASS`) :**
  * Contrat de schéma appliqué (`enforced: true`) sur `dim_players`.
  * Tests génériques (`unique`, `not_null`, `relationships`, `accepted_values`).
  * **3 tests SQL métier spécifiques** :
    1. `assert_positions_in_pitch.sql` : aucune position hors `[0, 105] × [0, 68]`.
    2. `assert_speed_max_40.sql` : aucune vitesse `> 40 km/h` ou `< 0`.
    3. `assert_22_players_per_second.sql` : exactement `22` joueurs présents à chaque seconde de chaque match.
* **12 contrôles Soda Core (`soda scan` → `12/12 PASSED`) :**
  * `fct_tracking` : `row_count = 237600`, `min(x) >= 0`, `max(x) <= 105`, `min(y) >= 0`, `max(y) <= 68`, `max(speed_kmh) <= 40`, `duplicate_count(tracking_key) = 0`.
  * `mart_player_stats` : `row_count = 44`, `min(distance_km) > 0`, `max(max_speed_kmh) <= 40`.
  * `mart_team_stats` : `row_count = 4`, `min(total_buts) >= 0`.

---

## 7. Application de présentation (`FOO-06`, `FOO-07`, `FOO-09`)

### 7.1 Match en direct (Kafka + `mplsoccer`) — `FOO-06`
![Match en direct — En-tête et score](images/Screenshot_5.png)

![Terrain mplsoccer en direct — 22 joueurs](images/Screenshot_6.png)

![Flux d'événements Kafka en direct](images/Screenshot_7.png)

### 7.2 Analyse d'après-match (Heatmap & Carte des tirs) — `FOO-07`
![Heatmap joueur et carte des tirs](images/Screenshot_8.png)

![Statistiques individuelles Gold](images/Screenshot_9.png)

### 7.3 Comparaison de deux matchs & Clustering ML (`K-Means`) — `FOO-09`
![Comparaison match_01 vs match_02](images/Screenshot_10.png)

![Clustering K-Means des profils physiques](images/Screenshot_11.png)

![Tableau des clusters joueurs](images/Screenshot_12.png)

---

## 8. Tableau de couverture du cahier des charges

| Réf. | Exigence | Type | Statut | Preuve |
| :--- | :--- | :--- | :--- | :--- |
| FOO-01 | 22 joueurs, 1 pos/s (90 min), >= 1 000 actions | OBL | Validé | `src/ingest_foot.py` (`Screenshot_14.png`) |
| FOO-02 | Rejeu Kafka réglable (`×1` à `×60`) | OBL | Validé | `src/producer_foot.py` (`Screenshot_7.png`) |
| FOO-03 | Silver Iceberg, grain = 1 joueur à 1 s | OBL | Validé | `spark/silver_iceberg.py` (`Screenshot_15.png`) |
| FOO-04 | Indicateurs Gold joueurs & équipes | OBL | Validé | `dbt_foot/models/marts/` (`Screenshot_9.png`) |
| FOO-05 | Contrôles `105×68 m`, `<= 40 km/h`, `22` joueurs/s | OBL | Validé | `dbt build` (`29/29`) & `soda scan` (`12/12`) |
| FOO-06 | Streamlit + `mplsoccer` terrain en direct et score | OBL | Validé | `app.py` onglet 1 (`Screenshot_5.png`, `Screenshot_6.png`) |
| FOO-07 | Streamlit + `mplsoccer` heatmap & carte des tirs | OBL | Validé | `app.py` onglet 2 (`Screenshot_8.png`) |
| FOO-08 | Statistiques glissantes 5 min (Spark Streaming) | OPT | Validé | `spark/stream_rolling.py` |
| FOO-09 | Comparaison 2 matchs & clustering `K-Means` | OPT | Validé | `app.py` onglet 3 (`Screenshot_10..12.png`) |

---

## 9. Limites et perspectives

* **Données synthétiques :** Les déplacements sont simulés autour de positions tactiques de base ; une piste d'évolution serait l'intégration de données open data (StatsBomb Open Data).
* **Stockage analytique vs service temps réel :** Les micro-lots temps réel écrivent un fichier JSON atomique local pour Streamlit et des fichiers Parquet en Bronze ; à plus grande échelle (plusieurs matchs simultanés), un magasin faible latence (PostgreSQL ou ClickHouse) ou une table Iceberg en streaming continu serait préférable.
* **Compaction Bronze :** Les petits fichiers générés en streaming (`s3://bronze/foot/stream/`) nécessitent une compaction périodique (`rewrite_data_files`).
