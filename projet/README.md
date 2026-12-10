# Projet Fil Rouge · Sujet 5 : Match de Football

Plateforme Lakehouse & Streaming temps réel autour de matchs de football simulés (22 joueurs/s sur 90 min, terrain 105×68 m, actions de jeu).

## Auteur
* **Sami Hilali** (`shilali003@gmail.com`)

## Architecture

    Sources Python (ingest_foot.py : 22 joueurs, 2 matchs, 118 800 pos + 1 600 actions/match)
       ├── [Batch] ──────────────────────▶ MinIO Bronze (s3://bronze/foot/ partitionné match_id)
       │                                        │
       │                                        ▼
       │                              Spark + Apache Iceberg (Silver : grain = 1 joueur / 1 sec,
       │                                  positions 105x68m, vitesse <= 40 km/h, MERGE, time travel)
       │                                        │
       │                                        ▼
       │                              dbt + DuckDB (Gold : schéma en étoile, contrat, 18 tests)
       │                                 + Soda Core (12 contrôles)
       │                                        │
       └── [Flux Kafka] producer_foot.py (x1..x60) ──▶ foot-tracking (clé player_id) & foot-events
                                                       ├──▶ consumer_foot.py ──▶ Live + MinIO Bronze
                                                       └──▶ Spark Structured Streaming (5 min)
                                                                   │
                                                                   ▼
                                              Streamlit + mplsoccer + scikit-learn (app.py)
       [Orchestration Dagster : pipeline/definitions.py — Bronze → Silver → Gold → Soda]

## Lancement rapide (moins de 5 commandes)

1. Démarrer l'infrastructure Docker (`MinIO`, `Iceberg REST`, `Spark`, `Kafka`) :
   `cp .env.example .env && docker compose up -d`
2. Activer l'environnement Python et ingérer Bronze :
   `source .venv/bin/activate && python src/ingest_foot.py`
3. Construire Silver (Iceberg), Gold (dbt) et valider Soda Core :
   `docker exec foot-spark spark-submit /home/iceberg/spark/silver_iceberg.py && (cd dbt_foot && dbt build) && soda scan -d foot -c soda/configuration.yml soda/checks.yml`
4. Lancer l'application Streamlit (`http://localhost:8501`) :
   `streamlit run app.py`
5. *(Optionnel — rejeu temps réel dans 2 terminaux)* :
   `python src/consumer_foot.py` puis `python src/producer_foot.py --match match_01 --speed 30`
