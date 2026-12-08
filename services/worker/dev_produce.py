"""Stand-in for ingest while it's being built (owner: B). Writes votes to Kafka the way ingest will,
including the ack log and stats:acked_total, so the worker, aggregator and checker can be tested alone.

docker compose run --rm -v ./data/acks:/acks worker python dev_produce.py --votes 200000 --rate 5000 --dup 0.1
"""
import argparse
import asyncio
import json
import os
import random
import signal
import sys
import time
import uuid

import redis.asyncio as aioredis
from aiokafka import AIOKafkaProducer

ZIPF_S = 1.2


async def main(args):
    contestants = list(range(1, int(os.environ.get("CONTESTANTS", "26")) + 1))
    weights = [1 / k ** ZIPF_S for k in contestants]
    producer = AIOKafkaProducer(bootstrap_servers=os.environ["KAFKA_BOOTSTRAP"], linger_ms=5, acks="all")
    redis = aioredis.from_url(os.environ["REDIS_URL"])
    await producer.start()
    run = uuid.uuid4().hex[:6]
    sent, started = 0, time.time()
    with open(f"/acks/dev-{run}.log", "a", buffering=1) as acks:
        for chunk_start in range(0, args.votes, 1000):
            chunk = min(1000, args.votes - chunk_start)
            users = [f"{run}-{chunk_start + i}" for i in range(chunk)]
            # Duplicates: the same user votes again, as a client retry would.
            users += random.sample(users, int(chunk * args.dup))
            futures, lines = [], []
            for user in users:
                contestant = random.choices(contestants, weights)[0]
                vote = {"vote_id": str(uuid.uuid4()), "user_id": user, "contestant_id": contestant, "ts": time.time()}
                futures.append(await producer.send("votes", json.dumps(vote).encode(), key=user.encode()))
                lines.append(f"{user},{contestant}\n")
            await asyncio.gather(*futures)
            acks.writelines(lines)
            await redis.incrby("stats:acked_total", len(set(users)))
            sent += len(users)
            await asyncio.sleep(max(0.0, started + sent / args.rate - time.time()))
    await producer.stop()
    print(f"sent {sent} messages ({args.votes} unique users) in {time.time() - started:.1f}s")


if __name__ == "__main__":
    # PID 1 in a container ignores SIGTERM unless it installs a handler; scenarios stop a background producer
    # with `docker stop` (SIGTERM) and expect it to stop writing right away.
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))
    parser = argparse.ArgumentParser()
    parser.add_argument("--votes", type=int, default=100_000, help="unique users")
    parser.add_argument("--rate", type=float, default=5000, help="messages per second")
    parser.add_argument("--dup", type=float, default=0.1, help="share of duplicate messages")
    asyncio.run(main(parser.parse_args()))
