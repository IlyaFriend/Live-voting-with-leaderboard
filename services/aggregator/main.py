"""Aggregator + leaderboard API (owner: B). Contract: docs/ARCHITECTURE.md#contract."""
import os

from fastapi import FastAPI, Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, Histogram, generate_latest

FLAGS = {name: os.environ.get(name, default) for name, default in {
    "LEADERBOARD_MODE": "snapshot",   # snapshot | count_star | ttl_cache
    "AGG_INTERVAL_MS": "1000",
    "CACHE_TTL_S": "5",
    "CONTESTANTS": "26",
    "VOTING_OPEN": "true",
}.items()}

SNAPSHOT_VOTES = Gauge("leaderboard_snapshot_votes", "Sum of votes in the current snapshot")
LAG_VOTES = Gauge("leaderboard_lag_votes", "stats:acked_total - snapshot sum")
LAG_SECONDS = Gauge("leaderboard_lag_seconds", "now - counted_through")
AGGREGATION = Histogram("aggregation_seconds", "Time to build one snapshot")
REQUESTS = Counter("leaderboard_requests", "GET /leaderboard responses", ["code"])
READ_LATENCY = Histogram("leaderboard_latency_seconds", "GET /leaderboard latency",
                         buckets=(.001, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10))

app = FastAPI()


@app.get("/health")
def health():
    return {"ok": True, "flags": FLAGS}


@app.get("/metrics")
def metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


# TODO(B): background task every AGG_INTERVAL_MS: SUM(counters) by contestant, counted_through = min(worker:last_ts),
#   store leaderboard:snapshot in Redis, update the gauges above.


@app.get("/leaderboard")
async def leaderboard():
    # TODO(B): snapshot -> read leaderboard:snapshot; count_star -> SELECT contestant_id, count(*) FROM votes GROUP BY 1
    #   on every request (scenario #1); ttl_cache -> count_star cached for CACHE_TTL_S (scenario #2).
    return Response(status_code=501)


@app.get("/results/final")
async def final_results():
    # TODO(B): 409 while VOTING_OPEN or consumer lag > 0, otherwise exact GROUP BY over votes.
    return Response(status_code=501)
