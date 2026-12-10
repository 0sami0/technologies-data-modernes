# Projet Fil Rouge · Sujet 5 : Match de Football

Plateforme Lakehouse & Streaming temps réel autour d'un match de football simulé (22 joueurs/s sur 90 min, 105×68 m, actions de jeu).

## Membres du groupe
* *(À compléter avec les noms des membres du groupe)*

## Architecture
* **Sources :** `src/ingest_foot.py` (référentiel 22 joueurs, 2 matchs × 118 800 positions + 1 600 actions)
* **Ingestion flux :** Apache Kafka (`foot-tracking` clé `player_id`, `foot-events`), `src/producer_foot.py` (×1 à ×60), `src/consumer_foot.py`
* **Temps réel (OPT) :** `spark/stream_rolling.py` (Spark Structured Streaming, fenêtres glissantes de 5 min)
* **Bronze :** MinIO (`s3://bronze/foot/`) partitionné par `match_id`
* **Silver :** Spark + Apache Iceberg (`spark/silver_iceberg.py`) — grain `(match_id, player_id, second_ts)`, positions corrigées dans 105×68 m, vitesse ≤ 40 km/h
* **Gold & Qualité :** dbt + DuckDB (`dbt_foot/`, schéma en étoile, contrat, 18 tests) + Soda Core (`soda/`, 12 contrôles)
* **Orchestration :** Dagster (`pipeline/definitions.py`, planification quotidienne)
* **Présentation :** Streamlit + `mplsoccer` + `scikit-learn` (`app.py`)

## Lancement rapide (moins de 5 commandes)

1. Démarrer l'infrastructure Docker :
   `cp .env.example .env && docker compose up -d`
2. Activer l'environnement Python et ingérer les données Bronze :
   `source .venv/bin/activate && python src/ingest_foot.py`
3. Construire Silver (Iceberg), Gold (dbt) et valider Soda :
   `docker exec foot-spark spark-submit /home/iceberg/spark/silver_iceberg.py && (cd dbt_foot && dbt build) && soda scan -d foot -c soda/configuration.yml soda/checks.yml`
4. Lancer l'application Streamlit (`http://localhost:8501`) :
   `streamlit run app.py`
5. *(Optionnel — rejeu en direct dans 2 terminaux)* :
   `python src/consumer_foot.py` puis `python src/producer_foot.py --match match_01 --speed 30`
