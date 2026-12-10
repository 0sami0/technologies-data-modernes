# Tableau de couverture — Sujet 5 : Match de football

| Réf. | Exigence | Type | Statut | Preuve / Fichier |
| :--- | :--- | :--- | :--- | :--- |
| FOO-01 | Générer un match complet : 22 joueurs, 1 pos/s, >= 1 000 actions | OBL | Fait | `src/ingest_foot.py` + `images/Screenshot_14.png` |
| FOO-02 | Rejeu du match en direct via Kafka à vitesse réglable (×1 à ×60) | OBL | Fait | `src/producer_foot.py` + `images/Screenshot_7.png` |
| FOO-03 | Table Silver Iceberg du tracking, grain = 1 joueur à 1 seconde | OBL | Fait | `spark/silver_iceberg.py` + `images/Screenshot_15.png` |
| FOO-04 | Indicateurs Gold : distance, sprints, vitesse max, actions par type | OBL | Fait | `dbt_foot/models/marts/` + `images/Screenshot_9.png` |
| FOO-05 | Contrôles : positions 105×68 m, vitesse <= 40 km/h, 22 joueurs/s | OBL | Fait | `dbt build` (18/18 PASS) + `soda scan` (12/12 PASSED) |
| FOO-06 | Streamlit : terrain `mplsoccer` avec positions en direct et score | OBL | Fait | `app.py` (onglet 1) + `images/Screenshot_5.png`, `images/Screenshot_6.png` |
| FOO-07 | Streamlit : heatmap `mplsoccer` d'un joueur + carte des tirs | OBL | Fait | `app.py` (onglet 2) + `images/Screenshot_8.png` |
| FOO-08 | Statistiques glissantes sur 5 min en Spark Structured Streaming | OPT | Fait | `spark/stream_rolling.py` (`data/live/rolling_parquet/`) |
| FOO-09 | Comparaison de 2 matchs simulés & clustering des profils | OPT | Fait | `app.py` (onglet 3) + `images/Screenshot_10.png`, `images/Screenshot_11.png`, `images/Screenshot_12.png` |
