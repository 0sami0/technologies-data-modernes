# Tableau de couverture — Sujet 5 : Match de football

| Réf. | Exigence | Type | Statut | Preuve / Fichier |
| :--- | :--- | :--- | :--- | :--- |
| FOO-01 | 22 joueurs, 1 pos/s (90 min), >= 1 000 actions | OBL | Fait | `src/ingest_foot.py` (118 800 pos + 1 600 actions/match) |
| FOO-02 | Rejeu du match via Kafka à vitesse réglable (x1 à x60) | OBL | Fait | `src/producer_foot.py --speed` + `foot-tracking`/`foot-events` |
| FOO-03 | Table Silver Iceberg, grain = 1 joueur à 1 seconde | OBL | Fait | `spark/silver_iceberg.py` (`demo.foot_silver.tracking`) |
| FOO-04 | Indicateurs Gold : distance, sprints, vitesse max, actions | OBL | Fait | `dbt_foot/models/marts/mart_player_stats.sql` & `mart_team_stats.sql` |
| FOO-05 | Contrôles : 105×68 m, vitesse <= 40 km/h, 22 joueurs/s | OBL | Fait | `dbt build` (18 tests PASS) + `soda scan` (12/12 PASSED) |
| FOO-06 | Streamlit : terrain mplsoccer en direct et score | OBL | Fait | `app.py` (onglet 1 + `src/consumer_foot.py`) |
| FOO-07 | Streamlit : heatmap mplsoccer joueur + carte des tirs | OBL | Fait | `app.py` (onglet 2) |
| FOO-08 | Statistiques glissantes 5 min en Spark Structured Streaming | OPT | Fait | `spark/stream_rolling.py` |
| FOO-09 | Comparaison de 2 matchs et clustering des profils | OPT | Fait | `app.py` (onglet 3, `match_01` vs `match_02` + `KMeans`) |
