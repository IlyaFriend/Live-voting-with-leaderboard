"""Aggregator + leaderboard API (owner: B). Contract: docs/ARCHITECTURE.md#contract.

Every AGG_INTERVAL_MS it sums the counter shards into an in-memory snapshot; GET /leaderboard serves that
snapshot, so a read costs the same no matter how many votes there are. The other LEADERBOARD_MODEs are the
anti-patterns from scenarios #1 and #2.
"""
import asyncio
import os
import time
from contextlib import asynccontextmanager

import asyncpg
import redis.asyncio as aioredis
from fastapi import FastAPI, Response
from fastapi.responses import JSONResponse
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, Histogram, generate_latest

LEADERBOARD_MODE = os.environ.get("LEADERBOARD_MODE", "snapshot")   # snapshot | count_star | ttl_cache
AGG_INTERVAL_S = int(os.environ.get("AGG_INTERVAL_MS", "1000")) / 1000
CACHE_TTL_S = float(os.environ.get("CACHE_TTL_S", "5"))
VOTING_OPEN = os.environ.get("VOTING_OPEN", "true") == "true"
PG_POOL_SIZE = 20

SNAPSHOT_VOTES = Gauge("leaderboard_snapshot_votes", "Sum of votes in the current snapshot")
LAG_VOTES = Gauge("leaderboard_lag_votes", "stats:acked_total - snapshot sum")
LAG_SECONDS = Gauge("leaderboard_lag_seconds", "now - counted_through")
AGGREGATION = Histogram("aggregation_seconds", "Time to build one snapshot")
REQUESTS = Counter("leaderboard_requests", "GET /leaderboard responses", ["code"])
# Lag as viewers see it: observed on every snapshot response, so it samples all phases of the interval
# (a gauge scraped every 2 s aliases when the interval is a multiple of 2 s).
SERVED_LAG = Histogram("leaderboard_served_lag_seconds", "lag_seconds of each snapshot response",
                       buckets=(.1, .25, .5, .75, 1, 1.25, 1.5, 2, 2.5, 3, 4, 5, 6, 8, 10, 15, 30, 60))
READ_LATENCY = Histogram("leaderboard_latency_seconds", "GET /leaderboard latency",
                         buckets=(.001, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10))

SUM_COUNTERS = "SELECT contestant_id, sum(n)::bigint AS votes FROM counters GROUP BY 1 ORDER BY 2 DESC, 1"
COUNT_VOTES = "SELECT contestant_id, count(*) AS votes FROM votes GROUP BY 1 ORDER BY 2 DESC, 1"

state = {"snapshot": None, "cache": None, "cache_at": 0.0}


async def read_progress(redis):
    """(counted_through, votes pending in Kafka, acked total) as the workers report them; Nones if Redis is down."""
    try:
        lag = {p: int(n) for p, n in (await redis.hgetall("worker:lag")).items()}
        last_ts = {p: float(t) for p, t in (await redis.hgetall("worker:last_ts")).items()}
        acked = await redis.get("stats:acked_total")
    except (OSError, aioredis.RedisError):
        return None, None, None
    # A partition with nothing pending is fully counted, so only partitions with lag hold the result back.
    # A lagging partition with no last_ts yet (fresh start, Redis restarted) makes the lag unknown: -1.
    behind = [last_ts.get(p, -1.0) for p, n in lag.items() if n > 0]
    counted_through = min(behind) if behind and min(behind) >= 0 else None
    # No worker has reported yet (fresh start, Redis restarted): the backlog is unknown, not zero.
    return counted_through, (sum(lag.values()) if lag else None), (int(acked) if acked else 0)


async def build_snapshot(conn, redis):
    started = time.time()
    counted_through, pending, acked = await read_progress(redis)
    rows = await conn.fetch(SUM_COUNTERS)
    total = sum(r["votes"] for r in rows)
    snapshot = {
        "snapshot_at": started,
        # Nothing pending -> everything committed before `started` is in this snapshot.
        "counted_through": started if pending == 0 else counted_through,
        "pending_in_queue": pending,
        "lag_votes": max(acked - total, 0) if acked is not None else None,
        "results": [{"contestant_id": r["contestant_id"], "votes": r["votes"]} for r in rows],
    }
    AGGREGATION.observe(time.time() - started)
    SNAPSHOT_VOTES.set(total)
    if snapshot["lag_votes"] is not None:
        LAG_VOTES.set(snapshot["lag_votes"])
    return snapshot


def current_lag_seconds():
    """Evaluated at scrape time, so the metric shows the snapshot's age between rebuilds too."""
    snapshot = state["snapshot"]
    if not snapshot or snapshot["counted_through"] is None:
        return float("nan")
    return time.time() - snapshot["counted_through"]


LAG_SECONDS.set_function(current_lag_seconds)


async def aggregate_forever(redis):
    # Own connection, so a flood of count(*) readers (scenario #1) can't starve the snapshot loop.
    conn = None
    while True:
        try:
            if conn is None or conn.is_closed():
                conn = await asyncpg.connect(os.environ["PG_DSN"])
            state["snapshot"] = await build_snapshot(conn, redis)
        except (OSError, asyncpg.PostgresError, asyncpg.InterfaceError) as e:
            # Keep serving the last snapshot; its counted_through makes the growing lag visible.
            print(f"aggregation failed: {e!r}", flush=True)
            conn = None
        await asyncio.sleep(AGG_INTERVAL_S)


def with_lag(snapshot):
    through = snapshot["counted_through"]
    return {**snapshot, "lag_seconds": round(time.time() - through, 3) if through is not None else None}


async def count_star(pool):
    rows = await pool.fetch(COUNT_VOTES)
    now = time.time()
    return {"snapshot_at": now, "counted_through": None, "lag_votes": None, "lag_seconds": None,
            "results": [{"contestant_id": r["contestant_id"], "votes": r["votes"]} for r in rows]}


async def cached_count_star(pool):
    # No lock on purpose: when the entry expires every concurrent reader misses at once (scenario #2).
    if state["cache"] is None or time.time() - state["cache_at"] > CACHE_TTL_S:
        state["cache"] = await count_star(pool)
        state["cache_at"] = time.time()
    return state["cache"]


@asynccontextmanager
async def lifespan(app):
    app.state.pool = await asyncpg.create_pool(os.environ["PG_DSN"], min_size=2, max_size=PG_POOL_SIZE)
    app.state.redis = aioredis.from_url(os.environ["REDIS_URL"], socket_timeout=1)
    task = asyncio.create_task(aggregate_forever(app.state.redis))
    print(f"aggregator started: mode={LEADERBOARD_MODE} interval={AGG_INTERVAL_S}s", flush=True)
    yield
    task.cancel()


app = FastAPI(lifespan=lifespan)


@app.get("/health")
def health():
    return {"ok": True, "mode": LEADERBOARD_MODE, "interval_s": AGG_INTERVAL_S, "voting_open": VOTING_OPEN}


@app.get("/metrics")
def metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get("/leaderboard")
async def leaderboard():
    started = time.perf_counter()
    try:
        if LEADERBOARD_MODE == "count_star":
            body, code = await count_star(app.state.pool), 200
        elif LEADERBOARD_MODE == "ttl_cache":
            body, code = await cached_count_star(app.state.pool), 200
        elif state["snapshot"] is None:
            body, code = {"error": "no snapshot yet"}, 503
        else:
            body, code = with_lag(state["snapshot"]), 200
            if body["lag_seconds"] is not None:
                SERVED_LAG.observe(body["lag_seconds"])
    except (OSError, asyncpg.PostgresError, asyncpg.InterfaceError) as e:
        body, code = {"error": f"database unavailable: {type(e).__name__}"}, 503
    REQUESTS.labels(code=str(code)).inc()
    READ_LATENCY.observe(time.perf_counter() - started)
    return JSONResponse(body, status_code=code)


@app.get("/results/final")
async def final_results():
    if VOTING_OPEN:
        return JSONResponse({"error": "voting window is still open"}, status_code=409)
    _, pending, _ = await read_progress(app.state.redis)
    if pending is None or pending > 0:
        return JSONResponse({"error": "votes are still being counted", "pending_in_queue": pending}, status_code=409)
    # The final result comes from `votes`, the source of truth, not from the counters.
    body = await count_star(app.state.pool)
    return {**body, "counted_through": body["snapshot_at"], "lag_votes": 0, "lag_seconds": 0}
