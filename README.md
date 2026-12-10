# Technologies Data Modernes — Plateforme Lakehouse & Streaming

## Auteur
* **Sami Hilali** (`shilali003@gmail.com`)

## Sujet fil rouge choisi
* **Sujet 5 · Match de football** (voir dossier `projet/`)

## Structure du dépôt
* `tp1/` — Socle technique et couche Bronze (Docker, MinIO, DuckDB, Parquet vs CSV) + `TP1.md`
* `tp2/` — Couche Silver avec Spark et Apache Iceberg (`MERGE INTO`, time travel, évolution de schéma, maintenance) + `TP2.md`
* `tp3/` — Couche Gold avec dbt-core, DuckDB et Soda Core (schéma en étoile, tests, contrat, lineage) + `TP3.md`
* `tp4/` — Orchestration Dagster (`dagster-dbt`) et streaming Apache Kafka KRaft + `TP4.md`
* `projet/` — Plateforme complète **Sujet 5 · Match de football** (Bronze MinIO, Silver Spark/Iceberg, Gold dbt/DuckDB + Soda, Streaming Kafka + Spark Structured Streaming, Orchestration Dagster, Application Streamlit + `mplsoccer` + `scikit-learn`)

## Lancement du projet fil rouge
Voir les instructions détaillées dans `projet/README.md` (démarrage complet en 4 commandes via `docker compose up -d`).
