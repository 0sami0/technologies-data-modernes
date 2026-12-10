import argparse, json, time
import pandas as pd
from confluent_kafka import Producer

parser = argparse.ArgumentParser(description="Rejeu d'un match via Kafka (x1 à x60)")
parser.add_argument("--match", default="match_01", help="Identifiant du match")
parser.add_argument("--speed", type=float, default=30.0, help="Vitesse de rejeu (1 à 60)")
parser.add_argument("--max-seconds", type=int, default=5400, help="Durée max de match à rejouer (s)")
args = parser.parse_args()

p = Producer({"bootstrap.servers": "localhost:9092", "enable.idempotence": True})

track = pd.read_parquet(f"data/bronze/match_id={args.match}/tracking.parquet")
events = pd.read_parquet(f"data/bronze/match_id={args.match}/events.parquet")

track_by_sec = {s: g.to_dict("records") for s, g in track[track["second_ts"] <= args.max_seconds].groupby("second_ts")}
events_by_sec = {s: g.to_dict("records") for s, g in events[events["second_ts"] <= args.max_seconds].groupby("second_ts")}

delay = 1.0 / max(1.0, min(60.0, args.speed))
print(f"Démarrage rejeu {args.match} à x{args.speed} (intervalle={delay:.3f}s/sec de match)...")

for sec in range(0, min(5400, args.max_seconds + 1)):
    for row in track_by_sec.get(sec, []):
        p.produce("foot-tracking", key=str(row["player_id"]), value=json.dumps(row))
    for ev in events_by_sec.get(sec, []):
        p.produce("foot-events", key=str(ev["player_id"]), value=json.dumps(ev))
    p.poll(0)
    if sec % 60 == 0:
        print(f"Minute {sec // 60}' envoyée")
    time.sleep(delay)

p.flush()
print("Rejeu terminé.")
