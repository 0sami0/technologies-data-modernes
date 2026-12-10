import io, os, random
import boto3
import numpy as np
import pandas as pd
from faker import Faker

fake = Faker("fr_FR")
Faker.seed(42)
random.seed(42)
np.random.seed(42)

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://localhost:9000")
MINIO_USER = os.getenv("MINIO_ROOT_USER", "minioadmin")
MINIO_PASS = os.getenv("MINIO_ROOT_PASSWORD", "minioadmin")

s3 = boto3.client(
    "s3",
    endpoint_url=MINIO_ENDPOINT,
    aws_access_key_id=MINIO_USER,
    aws_secret_access_key=MINIO_PASS,
)

# 1. Référentiel des 22 joueurs (2 équipes de 11)
# Positions de base sur un terrain 105 x 68 m
home_anchors = [
    ("GK", 5, 34), ("DEF", 22, 12), ("DEF", 20, 27), ("DEF", 20, 41), ("DEF", 22, 56),
    ("MID", 42, 18), ("MID", 40, 34), ("MID", 42, 50),
    ("FWD", 65, 16), ("FWD", 68, 34), ("FWD", 65, 52),
]
away_anchors = [
    ("GK", 100, 34), ("DEF", 83, 12), ("DEF", 85, 27), ("DEF", 85, 41), ("DEF", 83, 56),
    ("MID", 63, 18), ("MID", 65, 34), ("MID", 63, 50),
    ("FWD", 40, 16), ("FWD", 37, 34), ("FWD", 40, 52),
]

players = []
pid = 1
for team_id, team_name, anchors in [
    ("HOME", "Atlas FC", home_anchors),
    ("AWAY", "Rif United", away_anchors),
]:
    for idx, (role, bx, by) in enumerate(anchors, start=1):
        players.append({
            "player_id": pid,
            "jersey_num": idx,
            "player_name": fake.name(),
            "team_id": team_id,
            "team_name": team_name,
            "role": role,
            "base_x": float(bx),
            "base_y": float(by),
        })
        pid += 1

df_players = pd.DataFrame(players)
os.makedirs("data/bronze", exist_ok=True)
df_players.to_parquet("data/bronze/players.parquet", index=False)

buf = io.BytesIO()
df_players.to_parquet(buf, index=False)
s3.put_object(Bucket="bronze", Key="foot/players/players.parquet", Body=buf.getvalue())
print(f"Référentiel joueurs : {len(df_players)} joueurs écrits.")

def generate_match(match_id: str, match_date: str, seed: int):
    rng = np.random.default_rng(seed)
    n_secs = 5400  # 90 minutes = 5400 secondes
    n_players = len(df_players)
    secs = np.arange(n_secs, dtype=np.int32)

    # Mouvement réaliste (lissage exponentiel + oscillation tactique)
    t_rows = []
    for _, p in df_players.iterrows():
        phase = rng.uniform(0, 2 * np.pi)
        # Dérive lente (possession / attaque-défense)
        drift_x = 10.0 * np.sin(secs / 90.0 + phase) if p["role"] != "GK" else 2.5 * np.sin(secs / 120.0)
        drift_y = 6.0 * np.cos(secs / 70.0 + phase) if p["role"] != "GK" else 3.0 * np.cos(secs / 80.0)

        # Bruit lissé pour rester dans des vitesses plausibles (<= 36 km/h = 10 m/s)
        dx = rng.normal(0, 1.4, size=n_secs)
        dy = rng.normal(0, 1.2, size=n_secs)
        x = np.empty(n_secs, dtype=np.float64)
        y = np.empty(n_secs, dtype=np.float64)
        x[0] = p["base_x"]
        y[0] = p["base_y"]
        for t in range(1, n_secs):
            target_x = p["base_x"] + drift_x[t]
            target_y = p["base_y"] + drift_y[t]
            step_x = np.clip(0.15 * (target_x - x[t - 1]) + dx[t], -8.5, 8.5)
            step_y = np.clip(0.15 * (target_y - y[t - 1]) + dy[t], -6.5, 6.5)
            x[t] = np.clip(x[t - 1] + step_x, 0.2, 104.8)
            y[t] = np.clip(y[t - 1] + step_y, 0.2, 67.8)

        dist_m = np.zeros(n_secs, dtype=np.float64)
        dist_m[1:] = np.hypot(np.diff(x), np.diff(y))
        speed_kmh = np.clip(dist_m * 3.6, 0.0, 36.0)

        t_rows.append(pd.DataFrame({
            "match_id": match_id,
            "match_date": match_date,
            "second_ts": secs,
            "player_id": int(p["player_id"]),
            "x": np.round(x, 2),
            "y": np.round(y, 2),
            "speed_kmh": np.round(speed_kmh, 2),
        }))

    df_track = pd.concat(t_rows, ignore_index=True)

    # Injecter ~0.3% d'anomalies brutes (hors terrain / vitesse > 40 km/h) pour démontrer le nettoyage Silver
    bad_idx = rng.choice(len(df_track), size=350, replace=False)
    df_track.loc[bad_idx[:150], "x"] = rng.choice([-2.5, 107.4], size=150)
    df_track.loc[bad_idx[150:250], "y"] = rng.choice([-1.8, 70.2], size=100)
    df_track.loc[bad_idx[250:], "speed_kmh"] = rng.uniform(42.0, 58.0, size=100).round(2)

    # Événements de jeu (~1 600 actions)
    n_events = 1600
    ev_secs = np.sort(rng.integers(1, n_secs, size=n_events))
    ev_players = rng.choice(df_players["player_id"].values, size=n_events)
    ev_types = rng.choice(
        ["pass", "tackle", "interception", "foul", "shot"],
        p=[0.66, 0.12, 0.10, 0.06, 0.06],
        size=n_events,
    )
    events = []
    for i in range(n_events):
        pid_i = int(ev_players[i])
        p_row = df_players.iloc[pid_i - 1]
        etype = ev_types[i]
        ex = float(np.clip(p_row["base_x"] + rng.normal(0, 15), 2, 103))
        ey = float(np.clip(p_row["base_y"] + rng.normal(0, 14), 2, 66))
        if etype == "shot":
            end_x = 105.0 if p_row["team_id"] == "HOME" else 0.0
            end_y = float(np.clip(34.0 + rng.normal(0, 5.5), 24, 44))
            xg = float(np.round(rng.uniform(0.03, 0.48), 3))
            outcome = "goal" if rng.random() < xg * 0.45 else rng.choice(["saved", "off_target"])
        elif etype == "pass":
            dir_x = 12.0 if p_row["team_id"] == "HOME" else -12.0
            end_x = float(np.clip(ex + dir_x + rng.normal(0, 10), 1, 104))
            end_y = float(np.clip(ey + rng.normal(0, 12), 1, 67))
            xg = 0.0
            outcome = "success" if rng.random() < 0.82 else "fail"
        else:
            end_x, end_y, xg = ex, ey, 0.0
            outcome = "success" if rng.random() < 0.75 else "fail"

        events.append({
            "event_id": f"{match_id}_ev_{i+1:04d}",
            "match_id": match_id,
            "match_date": match_date,
            "second_ts": int(ev_secs[i]),
            "player_id": pid_i,
            "team_id": p_row["team_id"],
            "event_type": etype,
            "outcome": outcome,
            "x": round(ex, 2),
            "y": round(ey, 2),
            "end_x": round(end_x, 2),
            "end_y": round(end_y, 2),
            "xg": xg,
        })
    df_events = pd.DataFrame(events)

    os.makedirs(f"data/bronze/match_id={match_id}", exist_ok=True)
    df_track.to_parquet(f"data/bronze/match_id={match_id}/tracking.parquet", index=False)
    df_events.to_parquet(f"data/bronze/match_id={match_id}/events.parquet", index=False)

    for name, df in [("tracking", df_track), ("events", df_events)]:
        b = io.BytesIO()
        df.to_parquet(b, index=False)
        key = f"foot/{name}/match_id={match_id}/raw.parquet"
        s3.put_object(Bucket="bronze", Key=key, Body=b.getvalue())
    print(f"{match_id} : {len(df_track)} positions, {len(df_events)} actions envoyées en Bronze.")

generate_match("match_01", "2026-12-06", seed=101)
generate_match("match_02", "2026-12-10", seed=202)
