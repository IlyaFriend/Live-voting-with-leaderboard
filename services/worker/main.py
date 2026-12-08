"""Counter worker (owner: B). Contract: docs/ARCHITECTURE.md#contract.

Reads votes from Kafka, stores each vote once in `votes` and increments one random shard of its contestant
in `counters`, all in one transaction. Offsets are committed only after the transaction, so a crash means
redelivery, and redelivered votes are dropped by the primary key.
"""
import asyncio
import json
import os
import random
import time
import uuid
from collections import Counter as Tally
from datetime import datetime, timezone

import asyncpg
import redis.asyncio as aioredis
from aiokafka import AIOKafkaConsumer
from aiokafka.errors import CommitFailedError
from prometheus_client import Counter, Gauge, Histogram, start_http_server

COUNTER_SHARDS = int(os.environ.get("COUNTER_SHARDS", "16"))
BATCH_SIZE = int(os.environ.get("BATCH_SIZE", "500"))            # 1 = one transaction per vote (scenario #3)
IDEMPOTENT = os.environ.get("IDEMPOTENT", "true") == "true"      # false = count every message (scenario #5)
POLL_TIMEOUT_MS = 200
DB_RETRY_S = 1
REPORT_EVERY_S = 0.5   # with BATCH_SIZE=1 a Redis round trip per vote would distort scenario #3
# Outages and lock conflicts are worth retrying; anything else (a malformed message, a schema bug) should crash loudly.
TRANSIENT_DB_ERRORS = (OSError, asyncpg.PostgresConnectionError, asyncpg.InterfaceError,
                       asyncpg.TransactionRollbackError, asyncpg.OperatorInterventionError)

COUNTED = Counter("votes_counted", "Votes added to counters")
BATCH = Histogram("worker_batch_seconds", "Time to store one batch",
                  buckets=(.001, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5))
LAG = Gauge("kafka_consumer_lag", "Highwater - position per assigned partition", ["partition"])

INSERT_VOTES = """
    INSERT INTO votes (user_id, contestant_id, vote_id, voted_at)
    SELECT * FROM unnest($1::text[], $2::int[], $3::uuid[], $4::timestamptz[])
    ON CONFLICT (user_id) DO NOTHING
    RETURNING contestant_id
"""
UPSERT_COUNTERS = """
    INSERT INTO counters (contestant_id, shard, n)
    SELECT * FROM unnest($1::int[], $2::int[], $3::bigint[])
    ON CONFLICT (contestant_id, shard) DO UPDATE SET n = counters.n + EXCLUDED.n
"""


def shard_increments(contestant_ids):
    """(contestant, random shard) -> count, sorted so concurrent workers lock rows in the same order."""
    tally = Tally((c, random.randrange(COUNTER_SHARDS)) for c in contestant_ids)
    keys = sorted(tally)
    return [c for c, _ in keys], [s for _, s in keys], [tally[k] for k in keys]


async def store(pool, votes):
    """One transaction: new votes into `votes`, their contestants into counters. Returns how many were counted."""
    async with pool.acquire() as conn, conn.transaction():
        inserted = await conn.fetch(
            INSERT_VOTES,
            [v["user_id"] for v in votes],
            [v["contestant_id"] for v in votes],
            [uuid.UUID(v["vote_id"]) for v in votes],
            [datetime.fromtimestamp(v["ts"], timezone.utc) for v in votes],
        )
        # IDEMPOTENT=false is the bug from scenario #5: redelivered or duplicate votes are counted again.
        to_count = [r["contestant_id"] for r in inserted] if IDEMPOTENT else [v["contestant_id"] for v in votes]
        if to_count:
            await conn.execute(UPSERT_COUNTERS, *shard_increments(to_count))
    return len(to_count)


async def store_with_retry(pool, votes, while_waiting):
    """Postgres outages are expected (failure matrix): keep the batch and retry, offsets stay uncommitted.
    `while_waiting` keeps the lag metrics live, so the backlog shows up on the dashboard during the outage."""
    while True:
        try:
            return await store(pool, votes)
        except TRANSIENT_DB_ERRORS as e:
            print(f"store failed, retrying in {DB_RETRY_S}s: {e!r}", flush=True)
            await while_waiting()
            await asyncio.sleep(DB_RETRY_S)


async def report_progress(consumer, redis, last_ts):
    """Lag per assigned partition to Prometheus and Redis; the aggregator reads Redis to compute freshness."""
    lag = {}
    for tp in consumer.assignment():
        highwater = consumer.highwater(tp)
        if highwater is not None:
            lag[tp.partition] = max(highwater - await consumer.position(tp), 0)
    LAG.clear()
    for p, n in lag.items():
        LAG.labels(partition=str(p)).set(n)
    # A partition with nothing pending is counted up to now, not up to its last vote: otherwise the first vote
    # after a quiet period would make the leaderboard look as old as the quiet period.
    now = time.time()
    last_ts = {**last_ts, **{p: now for p, n in lag.items() if n == 0}}
    try:
        async with redis.pipeline(transaction=False) as pipe:
            if lag:
                pipe.hset("worker:lag", mapping=lag)
            if last_ts:
                pipe.hset("worker:last_ts", mapping=last_ts)
            await pipe.execute()
    except (OSError, aioredis.RedisError) as e:
        # Redis is only used for freshness reporting here; counting must go on without it.
        print(f"redis unavailable: {e!r}", flush=True)


async def run():
    pool = await asyncpg.create_pool(os.environ["PG_DSN"], min_size=1, max_size=2)
    redis = aioredis.from_url(os.environ["REDIS_URL"], socket_timeout=1)
    consumer = AIOKafkaConsumer(
        "votes",
        bootstrap_servers=os.environ["KAFKA_BOOTSTRAP"],
        group_id="counters",
        enable_auto_commit=False,
        auto_offset_reset="earliest",
    )
    await consumer.start()
    print(f"worker started: shards={COUNTER_SHARDS} batch={BATCH_SIZE} idempotent={IDEMPOTENT}", flush=True)
    last_ts, reported_at = {}, 0.0
    try:
        while True:
            batches = await consumer.getmany(timeout_ms=POLL_TIMEOUT_MS, max_records=BATCH_SIZE)
            by_partition = {tp.partition: [json.loads(r.value) for r in recs] for tp, recs in batches.items() if recs}
            if by_partition:
                started = time.perf_counter()
                votes = [v for vs in by_partition.values() for v in vs]
                COUNTED.inc(await store_with_retry(pool, votes, lambda: report_progress(consumer, redis, {})))
                BATCH.observe(time.perf_counter() - started)
                try:
                    await consumer.commit()
                except CommitFailedError as e:
                    # Partitions moved to another worker mid-batch; it will redeliver, and the primary key drops repeats.
                    print(f"commit failed after rebalance: {e!r}", flush=True)
                last_ts.update({p: max(v["ts"] for v in vs) for p, vs in by_partition.items()})
            if time.monotonic() - reported_at >= REPORT_EVERY_S:
                await report_progress(consumer, redis, last_ts)
                last_ts, reported_at = {}, time.monotonic()
    finally:
        await consumer.stop()


if __name__ == "__main__":
    start_http_server(8000)
    asyncio.run(run())
