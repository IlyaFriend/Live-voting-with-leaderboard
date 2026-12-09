"""Ingest API (owner: A). Contract: docs/ARCHITECTURE.md#contract."""
import asyncio
import json
import os
import random
import socket
import time
import uuid
from contextlib import asynccontextmanager

import asyncpg
import redis.asyncio as aioredis
from aiokafka import AIOKafkaProducer
from aiokafka import errors as kafka_errors
from fastapi import FastAPI, Request, Response
from fastapi.responses import JSONResponse
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, Histogram, generate_latest
from redis.exceptions import ConnectionError as RedisConnectionError, RedisError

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

WRITE_MODE = FLAGS["WRITE_MODE"]
ACK_BEFORE_WRITE = FLAGS["ACK_MODE"] == "before_write"
DEDUP = FLAGS["DEDUP"] == "redis"
KEY_BY_CONTESTANT = FLAGS["KAFKA_KEY"] == "contestant_id"
MAX_INFLIGHT = int(FLAGS["MAX_INFLIGHT"])
VOTING_OPEN = FLAGS["VOTING_OPEN"].lower() == "true"
CONTESTANTS = int(FLAGS["CONTESTANTS"])
COUNTER_SHARDS = int(FLAGS["COUNTER_SHARDS"])

REDIS_URL = os.environ.get("REDIS_URL", "redis://localhost:6379/0")
KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
PG_DSN = os.environ.get("PG_DSN", "postgresql://vote:vote@localhost:5432/vote")
TOPIC = "votes"
KAFKA_TIMEOUT_S = float(os.environ.get("KAFKA_TIMEOUT_S", "2"))   # longer than this -> 503
# Not lower: under load the event loop itself delays replies by tens of ms, and a false timeout skips dedup.
# A stopped Redis fails fast anyway (connection refused).
REDIS_TIMEOUT_S = float(os.environ.get("REDIS_TIMEOUT_S", "0.5"))
REDIS_BACKOFF_S = 1.0             # after a Redis error, skip Redis for this long
PG_POOL_SIZE = int(os.environ.get("PG_POOL_SIZE", "10"))
# WRITE_MODE=sync_db: extra time each transaction holds its connection, standing in for a database across the
# network with a synchronous replica (a few ms per commit). On a laptop a commit takes well under 1 ms.
DB_DELAY_MS = float(os.environ.get("DB_DELAY_MS", "0"))
ACKS_DIR = os.environ.get("ACKS_DIR", "/acks")
HOSTNAME = socket.gethostname()

VOTES = Counter("votes_received", "POST /vote outcomes", ["result"])  # accepted|duplicate|rejected|shed|error
LATENCY = Histogram("vote_latency_seconds", "POST /vote latency",
                    buckets=(.001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5))
INFLIGHT = Gauge("ingest_inflight", "POST /vote requests being processed")
REDIS_ERRORS = Counter("ingest_redis_errors", "Redis calls that failed open", ["error"])
KAFKA_ERRORS = Counter("ingest_kafka_errors", "Kafka writes that failed (vote not acked)", ["error"])


class State:
    producer: AIOKafkaProducer | None = None   # None until the first successful connect
    redis: aioredis.Redis
    pg: asyncpg.Pool | None = None
    acks = None                                 # ack log file
    inflight = 0
    redis_down_until = 0.0
    background: set[asyncio.Task] = set()      # ACK_MODE=before_write produce tasks
    kafka_logged: dict[str, float] = {}


S = State()


async def connect_kafka():
    """Retry until Redpanda is reachable; /vote returns 503 meanwhile."""
    while True:
        producer = AIOKafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP,
            acks="all",
            enable_idempotence=True,     # producer retries don't create duplicates in the log
            linger_ms=5,                 # small batches: more throughput for +5 ms latency
            request_timeout_ms=int(KAFKA_TIMEOUT_S * 1000),
        )
        try:
            await producer.start()
            S.producer = producer
            print("kafka producer started", flush=True)
            return
        except Exception as e:  # noqa: BLE001
            print("kafka not ready:", e, flush=True)
            await producer.stop()
            await asyncio.sleep(1)


@asynccontextmanager
async def lifespan(_app):
    print("ingest flags:", FLAGS, flush=True)
    S.redis = aioredis.from_url(REDIS_URL, socket_timeout=REDIS_TIMEOUT_S,
                                socket_connect_timeout=REDIS_TIMEOUT_S, max_connections=200)
    os.makedirs(ACKS_DIR, exist_ok=True)
    S.acks = open(os.path.join(ACKS_DIR, f"{HOSTNAME}.log"), "a", buffering=1)
    if WRITE_MODE == "sync_db":
        S.pg = await asyncpg.create_pool(PG_DSN, min_size=PG_POOL_SIZE, max_size=PG_POOL_SIZE)
    kafka_task = asyncio.create_task(connect_kafka()) if WRITE_MODE == "queue" else None
    yield
    if kafka_task:
        kafka_task.cancel()
    if S.background:
        await asyncio.gather(*S.background, return_exceptions=True)
    if S.producer:
        await S.producer.stop()
    if S.pg:
        await S.pg.close()
    await S.redis.aclose()
    S.acks.close()


app = FastAPI(lifespan=lifespan)


@app.get("/health")
def health():
    return {"ok": True, "kafka": S.producer is not None, "flags": FLAGS}


@app.get("/metrics")
def metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


# --- Redis: a filter only, so every call fails open ---------------------------

def redis_usable() -> bool:
    return time.monotonic() >= S.redis_down_until


def redis_failed(e: Exception):
    """Skip Redis for a while only when it is down; a single slow reply under overload just fails this call."""
    REDIS_ERRORS.labels(type(e).__name__).inc()
    # The async pool raises a plain ConnectionError when all its connections are busy: that means ingest is
    # overloaded, not that Redis is down, so it fails open for this call only (found in the ceiling run).
    if not isinstance(e, RedisConnectionError) or "Too many connections" in str(e):
        return
    if redis_usable():
        print("redis down, skipping it for", REDIS_BACKOFF_S, "s:", e, flush=True)
    S.redis_down_until = time.monotonic() + REDIS_BACKOFF_S


async def already_voted(user_id: str) -> bool:
    if not DEDUP or not redis_usable():
        return False
    try:
        return bool(await S.redis.exists(f"voted:{user_id}"))
    except RedisError as e:
        redis_failed(e)
        return False


async def after_ack(user_id: str, contestant_id: int):
    S.acks.write(f"{user_id},{contestant_id}\n")
    if not redis_usable():
        return
    try:
        pipe = S.redis.pipeline(transaction=False)
        if DEDUP:
            pipe.set(f"voted:{user_id}", 1)
        pipe.incr("stats:acked_total")
        await pipe.execute()
    except RedisError as e:
        redis_failed(e)


# --- writes --------------------------------------------------------------------

async def produce(vote: dict):
    key = str(vote["contestant_id"]) if KEY_BY_CONTESTANT else vote["user_id"]
    await asyncio.wait_for(
        S.producer.send_and_wait(TOPIC, json.dumps(vote).encode(), key=key.encode()),
        KAFKA_TIMEOUT_S)


# Errors after which an idempotent producer never recovers: after an unclean broker restart its sequence numbers
# no longer match what the broker kept, and every later write fails at once. A new producer gets a new id.
FATAL_PRODUCER_ERRORS = tuple(getattr(kafka_errors, name) for name in (
    "OutOfOrderSequenceNumber", "UnknownProducerIdError", "ProducerFenced", "InvalidProducerEpoch",
    "IllegalStateError") if hasattr(kafka_errors, name))


def kafka_failed(e: Exception):
    """Log produce errors by type (at most once a second each); replace the producer after a fatal one."""
    name = type(e).__name__
    KAFKA_ERRORS.labels(name).inc()
    now = time.monotonic()
    if now - S.kafka_logged.get(name, 0) >= 1:
        S.kafka_logged[name] = now
        print(f"kafka produce failed: {name}: {e}", flush=True)
    if isinstance(e, FATAL_PRODUCER_ERRORS) and S.producer is not None:
        old, S.producer = S.producer, None      # /vote answers 503 until the new producer is up
        task = asyncio.create_task(replace_producer(old))
        S.background.add(task)
        task.add_done_callback(S.background.discard)


async def replace_producer(old: AIOKafkaProducer):
    print("replacing the kafka producer", flush=True)
    try:
        await asyncio.wait_for(old.stop(), 5)
    except Exception:  # noqa: BLE001
        pass
    await connect_kafka()


async def produce_in_background(vote: dict):
    try:
        await produce(vote)
    except Exception as e:  # noqa: BLE001  # already acked: the vote is lost (scenario #6)
        kafka_failed(e)


async def write_db(vote: dict) -> bool:
    """WRITE_MODE=sync_db (scenario #4): store the vote and count it in one transaction. False = duplicate."""
    async with S.pg.acquire() as conn, conn.transaction():
        inserted = await conn.fetchval(
            "INSERT INTO votes (user_id, contestant_id, vote_id, voted_at) "
            "VALUES ($1, $2, $3, to_timestamp($4)) ON CONFLICT (user_id) DO NOTHING RETURNING contestant_id",
            vote["user_id"], vote["contestant_id"], uuid.UUID(vote["vote_id"]), vote["ts"])
        if DB_DELAY_MS:
            await conn.execute("SELECT pg_sleep($1)", DB_DELAY_MS / 1000)
        if inserted is None:
            return False
        await conn.execute(
            "INSERT INTO counters (contestant_id, shard, n) VALUES ($1, $2, 1) "
            "ON CONFLICT (contestant_id, shard) DO UPDATE SET n = counters.n + 1",
            vote["contestant_id"], random.randrange(COUNTER_SHARDS))
    return True


# --- POST /vote ----------------------------------------------------------------

def parse(body: bytes) -> tuple[str, int] | None:
    try:
        data = json.loads(body)
    except ValueError:
        return None
    if not isinstance(data, dict):
        return None
    user_id, contestant_id = data.get("user_id"), data.get("contestant_id")
    if not isinstance(user_id, str) or not 0 < len(user_id) <= 64:
        return None
    if type(contestant_id) is not int or not 1 <= contestant_id <= CONTESTANTS:
        return None
    return user_id, contestant_id


def reply(result: str, status: int, body: dict | None = None, headers: dict | None = None) -> Response:
    VOTES.labels(result).inc()
    if body is None:
        return Response(status_code=status, headers=headers)
    return JSONResponse(body, status_code=status, headers=headers)


@app.post("/vote")
async def vote(request: Request):
    if MAX_INFLIGHT and S.inflight >= MAX_INFLIGHT:
        return reply("shed", 429, headers={"Retry-After": "1"})
    S.inflight += 1
    INFLIGHT.inc()
    start = time.perf_counter()
    try:
        return await handle_vote(await request.body())
    finally:
        S.inflight -= 1
        INFLIGHT.dec()
        LATENCY.observe(time.perf_counter() - start)


async def handle_vote(body: bytes) -> Response:
    if not VOTING_OPEN:
        return reply("rejected", 403)
    parsed = parse(body)
    if parsed is None:
        return reply("rejected", 400)
    user_id, contestant_id = parsed

    if await already_voted(user_id):
        return reply("duplicate", 409)

    vote_id = str(uuid.uuid4())
    vote = {"vote_id": vote_id, "user_id": user_id, "contestant_id": contestant_id, "ts": time.time()}

    if WRITE_MODE == "sync_db":
        try:
            if not await write_db(vote):
                return reply("duplicate", 409)
        except Exception as e:  # noqa: BLE001
            print("postgres write failed:", e, flush=True)
            return reply("error", 503)
    elif S.producer is None:
        return reply("error", 503)
    elif ACK_BEFORE_WRITE:
        task = asyncio.create_task(produce_in_background(vote))
        S.background.add(task)
        task.add_done_callback(S.background.discard)
    else:
        try:
            await produce(vote)
        except Exception as e:  # noqa: BLE001  # timeout or broker error: not acked, the client retries
            kafka_failed(e)
            return reply("error", 503)

    await after_ack(user_id, contestant_id)
    return reply("accepted", 202, {"vote_id": vote_id})
