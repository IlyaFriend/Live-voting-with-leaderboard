"""Ingest API (owner: A). Contract: docs/ARCHITECTURE.md#contract."""
import os

from fastapi import FastAPI, Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, Histogram, generate_latest

FLAGS = {name: os.environ.get(name, default) for name, default in {
    "WRITE_MODE": "queue",        # queue | sync_db
    "ACK_MODE": "after_write",    # after_write | before_write
    "DEDUP": "redis",             # redis | off
    "KAFKA_KEY": "user_id",       # user_id | contestant_id
    "MAX_INFLIGHT": "0",          # 0 = no load shedding
    "VOTING_OPEN": "true",
    "CONTESTANTS": "26",
    "COUNTER_SHARDS": "16",       # used only by WRITE_MODE=sync_db
}.items()}

VOTES = Counter("votes_received", "POST /vote outcomes", ["result"])  # accepted|duplicate|rejected|shed|error
LATENCY = Histogram("vote_latency_seconds", "POST /vote latency",
                    buckets=(.001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5))
INFLIGHT = Gauge("ingest_inflight", "POST /vote requests being processed")

app = FastAPI()


@app.get("/health")
def health():
    return {"ok": True, "flags": FLAGS}


@app.get("/metrics")
def metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.post("/vote")
async def vote():
    # TODO(A): validate body + window (400/403), shed load when MAX_INFLIGHT exceeded (429 + Retry-After),
    #   dedup rule from the contract (EXISTS -> produce -> SET), Kafka produce (503 if it fails),
    #   ack log line to /acks/<hostname>.log, INCR stats:acked_total, metrics above.
    #   WRITE_MODE=sync_db: INSERT votes + counters in one Postgres transaction instead of Kafka (scenario #4).
    #   ACK_MODE=before_write: return 202 first, produce in the background (scenario #6).
    return Response(status_code=501)
