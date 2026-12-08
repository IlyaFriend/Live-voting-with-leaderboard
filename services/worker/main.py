"""Counter worker (owner: B). Contract: docs/ARCHITECTURE.md#contract."""
import os
import time

from prometheus_client import Counter, Gauge, Histogram, start_http_server

FLAGS = {name: os.environ.get(name, default) for name, default in {
    "COUNTER_SHARDS": "16",
    "BATCH_SIZE": "500",          # 1 = one transaction per vote (scenario #3)
    "IDEMPOTENT": "true",         # false = plain INSERT, no PK check (scenario #5)
}.items()}

COUNTED = Counter("votes_counted", "Votes newly stored in Postgres (duplicates excluded)")
BATCH = Histogram("worker_batch_seconds", "Time to store one batch",
                  buckets=(.001, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5))
LAG = Gauge("kafka_consumer_lag", "Highwater - position per assigned partition", ["partition"])


def main():
    start_http_server(8000)
    print("worker flags:", FLAGS, flush=True)
    # TODO(B): consume topic `votes` (group `counters`, manual commit), per batch in one transaction:
    #   INSERT votes ... ON CONFLICT DO NOTHING RETURNING contestant_id -> upsert counters on a random shard,
    #   upsert counters sorted by (contestant_id, shard) to avoid deadlocks,
    #   commit offsets after the DB commit, HSET worker:last_ts <partition> <max ts>, update metrics.
    while True:
        time.sleep(1)


if __name__ == "__main__":
    main()
