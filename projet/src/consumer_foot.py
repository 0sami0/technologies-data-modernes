import io, json, os, sys, time, uuid
import boto3, pandas as pd
from confluent_kafka import Consumer

c = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": "foot-bronze-live",
    "auto.offset.reset": "latest",
    "enable.auto.commit": False,
})
c.subscribe(["foot-tracking", "foot-events"])

s3 = boto3.client(
    "s3",
    endpoint_url=os.getenv("MINIO_ENDPOINT", "http://localhost:9000"),
    aws_access_key_id=os.getenv("MINIO_ROOT_USER", "minioadmin"),
    aws_secret_access_key=os.getenv("MINIO_ROOT_PASSWORD", "minioadmin"),
)

os.makedirs("data/live", exist_ok=True)
live_positions = {}
score = {"HOME": 0, "AWAY": 0}
recent_events = []
track_buf, event_buf = [], []
last_flush = time.time()
last_live_write = 0.0

print("Consommateur temps réel démarré (Ctrl+C pour arrêter)...")
try:
    while True:
        msg = c.poll(0.2)
        if msg is not None and not msg.error():
            payload = json.loads(msg.value())
            topic = msg.topic()
            if topic == "foot-tracking":
                # Nettoyage léger pour l'affichage direct
                payload["x"] = max(0.0, min(105.0, float(payload["x"])))
                payload["y"] = max(0.0, min(68.0, float(payload["y"])))
                payload["speed_kmh"] = min(40.0, float(payload["speed_kmh"]))
                live_positions[str(payload["player_id"])] = payload
                track_buf.append(payload)
            elif topic == "foot-events":
                if payload.get("outcome") == "goal":
                    score[payload["team_id"]] = score.get(payload["team_id"], 0) + 1
                recent_events.append(payload)
                recent_events = recent_events[-15:]
                event_buf.append(payload)

        now = time.time()
        if live_positions and now - last_live_write >= 0.5:
            sec = max(v["second_ts"] for v in live_positions.values())
            state = {
                "second_ts": sec,
                "score": score,
                "positions": list(live_positions.values()),
                "recent_events": recent_events,
            }
            tmp = "data/live/live_state.json.tmp"
            with open(tmp, "w") as f:
                json.dump(state, f)
            os.replace(tmp, "data/live/live_state.json")
            last_live_write = now

        if (track_buf or event_buf) and (len(track_buf) >= 1500 or now - last_flush >= 10):
            if track_buf:
                b = io.BytesIO()
                pd.DataFrame(track_buf).to_parquet(b, index=False)
                s3.put_object(Bucket="bronze", Key=f"foot/stream/tracking/{uuid.uuid4()}.parquet", Body=b.getvalue())
            if event_buf:
                b = io.BytesIO()
                pd.DataFrame(event_buf).to_parquet(b, index=False)
                s3.put_object(Bucket="bronze", Key=f"foot/stream/events/{uuid.uuid4()}.parquet", Body=b.getvalue())
            c.commit(asynchronous=False)
            print(f"Flush Bronze stream : {len(track_buf)} positions, {len(event_buf)} actions")
            track_buf, event_buf = [], []
            last_flush = now
except KeyboardInterrupt:
    sys.exit(0)
finally:
    c.close()
