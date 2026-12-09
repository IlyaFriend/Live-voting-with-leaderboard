# Architecture

## Data flow

```mermaid
flowchart LR
    K6[k6<br/>Zipf voters + leaderboard readers] --> NGINX[nginx]
    NGINX -->|POST /vote| ING[ingest-api ×3]
    ING -->|EXISTS / SET voted:user| REDIS[(Redis<br/>dedup filter)]
    ING -->|produce, key = user_id| KAFKA[[Redpanda<br/>topic votes, 8 partitions]]
    KAFKA --> W[counter-worker ×4]
    W -->|INSERT votes ON CONFLICT DO NOTHING<br/>+ UPDATE counters shard| PG[(Postgres<br/>votes + counters)]
    W -->|last processed ts| REDIS
    AGG[aggregator] -->|every T ms: SUM counters| PG
    AGG -->|worker lag, last ts| REDIS
    NGINX -->|GET /leaderboard| AGG
    PROM[Prometheus] -.scrape.-> ING & W & AGG
    GRAF[Grafana] -.-> PROM
```

| Component | Owner | Role |
|---|---|---|
| ingest-api | A | Validates a vote, filters duplicates, writes it to Kafka, acks only after the write |
| counter-worker | B | Consumes votes, stores each vote once, increments a sharded counter |
| aggregator | B | Periodically sums the shards into a snapshot, serves the leaderboard and the final result |
| k6 | A | Load generator: Zipf voters, spikes, retries, leaderboard readers |
| Prometheus + Grafana | B | One dashboard for every scenario, annotations mark when a scenario starts |

## Decisions and why

| Decision | Why | Scenario that shows what happens without it |
|---|---|---|
| Kafka between ingest and counting | Absorbs bursts; ingest latency doesn't depend on the database | #4 retry storm |
| Ack only after Kafka confirmed the write | An acked vote is never lost | #6 ack before write |
| Kafka message key = `user_id` | Spreads load over partitions evenly | #8 hot partition |
| Redis is only a filter; `votes.user_id PRIMARY KEY` is the guarantee | Exact count even if Redis dies or a duplicate slips through | #5 no dedup, kill Redis |
| Sharded counters `(contestant_id, shard)` | No single hot row for the favourite | #3 hot counter |
| Leaderboard is a precomputed snapshot, not a query | Reading costs O(1) regardless of the number of votes | #1 `count(*)`, #2 TTL cache stampede |
| Load shedding (`429 + Retry-After`) + client backoff with jitter | The system recovers after overload | #4 retry storm, step (b) |

The leaderboard is eventually consistent (L5): it reports how far behind it is (`lag_votes`, `lag_seconds`).
The final result is exact: it is `SELECT contestant_id, count(*) FROM votes GROUP BY 1` after the window closes.

## Storage and the write path (L3)

Every vote is written twice: appended to the Kafka/Redpanda log (sequential segment files, the same idea as
an LSM commit log) and inserted into `votes` in Postgres, a heap plus a B-tree index on `user_id`. User ids
arrive in random order, so each insert touches a random leaf page of that index. Scenario
[09](../scenarios/09-write-path-lsm/) measures what that costs: about 2.3 times slower than sequential keys of the same length
while the index fits in memory, and eight times slower at 10M rows once the index outgrows `shared_buffers` (from about 6.75M
rows here), which a 5 to 10M-vote show reaches.

Part 2 of the same scenario sends the vote stream to RocksDB, an LSM store: it writes 6.6 times fewer bytes to
disk, but the "first write wins" check makes every insert a read first, and by 5M rows its insert rate falls
to Postgres' level (about 40,000 rows/s). An LSM store (Cassandra, ScyllaDB) also gives up the single transaction
"store the vote if new and increment its counter" that makes our counting exactly-once. We keep Postgres for
the prototype and note the switch point in the results.

## Contract

Everything below is shared between A and B. Change it only by agreement, in a separate PR.

### HTTP (through nginx, `localhost:8080`)

`POST /vote` body `{"user_id": "u123", "contestant_id": 7}`

| Status | Meaning |
|---|---|
| 202 `{"vote_id": "<uuid>"}` | Accepted and written to Kafka |
| 409 | This user has already voted (client treats it as success, no retry) |
| 400 | Unknown contestant or malformed body |
| 403 | Voting window is closed |
| 429 + `Retry-After` | Load shedding (`MAX_INFLIGHT` exceeded) |
| 503 | Kafka is unavailable. The vote is not acked; the client retries |

`GET /leaderboard`

```json
{"snapshot_at": 1765220000.12, "counted_through": 1765219999.40,
 "pending_in_queue": 830, "lag_votes": 1240, "lag_seconds": 0.72,
 "results": [{"contestant_id": 3, "votes": 120344}, {"contestant_id": 1, "votes": 98012}]}
```

`GET /results/final` returns the same shape with `lag_* = 0`, computed from `votes`; 409 while the window is open
(`VOTING_OPEN=true`) or while the consumer lag is not yet 0.

### Dedup rule (A)

1. If `voted:{user_id}` exists, return 409.
2. Produce to Kafka and wait for the broker ack.
3. `SET voted:{user_id} 1`, then return 202.

The key is set after the write, so a crash between steps never loses a vote: the client retries and the
duplicate, if any, is dropped by the `votes` primary key. Two concurrent requests of the same user can both
reach Kafka; that is fine for the same reason. Redis only removes most duplicates early.

### Kafka

- Topic `votes`, 8 partitions (≥ the max number of workers), consumer group `counters`.
- Key: `user_id` (or `contestant_id` when `KAFKA_KEY=contestant_id`, scenario #8).
- Value (JSON): `{"vote_id": "<uuid>", "user_id": "u123", "contestant_id": 7, "ts": 1765220000.123}`
  (`ts` = time ingest accepted the vote, epoch seconds).
- Workers commit offsets after the Postgres transaction commits: at-least-once delivery + idempotent insert =
  each vote counted exactly once.

### Postgres

See [`db/init.sql`](../db/init.sql). A worker processes a batch in one transaction:

```sql
INSERT INTO votes (user_id, contestant_id, vote_id, voted_at) VALUES ... ON CONFLICT (user_id) DO NOTHING
RETURNING contestant_id;
-- then, only for the returned rows:
INSERT INTO counters (contestant_id, shard, n) VALUES ($1, floor(random() * $COUNTER_SHARDS), $k)
ON CONFLICT (contestant_id, shard) DO UPDATE SET n = counters.n + EXCLUDED.n;
```

Upsert counter rows in a fixed order (sorted by `contestant_id, shard`), otherwise concurrent batches deadlock.

The aggregator keeps the snapshot in memory: it is rebuilt from `counters` within one interval after a restart.

Lag: `counted_through` is the min over partitions of `worker:last_ts`, keyed by partition so a killed
or rescaled worker leaves no stale entry. When the consumer lag is 0 on every partition, `lag_seconds = 0`
(otherwise it would grow after the load stops although everything is counted).

### Redis keys

| Key | Writer | Reader |
|---|---|---|
| `voted:{user_id}` | ingest | ingest |
| `stats:acked_total` (INCR after each 202; resets if Redis dies, so `lag_votes` is approximate then) | ingest | aggregator (`lag_votes`) |
| `worker:last_ts` (hash: field = partition, value = `ts` of the last committed vote in it) | worker | aggregator (`counted_through`) |
| `worker:lag` (hash: field = partition, value = messages not yet processed) | worker | aggregator (`pending_in_queue`, final result) |

### Ack log (for the invariant checker)

After each 202 the ingest replica appends `user_id,contestant_id` to `/acks/<hostname>.log`
(line-buffered; bind-mounted to `./data/acks`). It is kept out of Redis because Redis is one of the kill targets.

### Flags (env vars, set by `scenarios/*/run.py`)

| Flag | Service | Values (default first) | Scenario |
|---|---|---|---|
| `WRITE_MODE` | ingest | `queue` \| `sync_db` | #4 |
| `ACK_MODE` | ingest | `after_write` \| `before_write` | #6 |
| `DEDUP` | ingest | `redis` \| `off` | #5 |
| `KAFKA_KEY` | ingest | `user_id` \| `contestant_id` | #8 |
| `MAX_INFLIGHT` | ingest | `0` (off) \| N | #4 (b) |
| `VOTING_OPEN` | ingest, aggregator | `true` \| `false` | final result |
| `CONTESTANTS` | ingest, aggregator | `26` (ids 1..26) | |
| `COUNTER_SHARDS` | worker, ingest (`sync_db`) | `16` \| 1, 4, 64 | #3 |
| `BATCH_SIZE` | worker | `500` \| 1 (one transaction per vote) | #3 |
| `IDEMPOTENT` | worker | `true` \| `false` (plain INSERT without the PK check, counts every message) | #5 |
| `WORKER_REPLICAS` | compose | `4` | #3, #8 |
| `LEADERBOARD_MODE` | aggregator | `snapshot` \| `count_star` \| `ttl_cache` | #1, #2 |
| `AGG_INTERVAL_MS` | aggregator | `1000` | lag grid |
| `CACHE_TTL_S` | aggregator | `5` | #2 |

k6 options (`-e NAME=value`): `PROFILE` (`steady` \| `spike` \| `readers`), `RATE` (votes/s), `RETRY`
(`none` \| `immediate` \| `backoff`), `TIMEOUT_MS`, `READERS` (leaderboard polling users).

### Metrics

| Metric | Type | Labels | Service |
|---|---|---|---|
| `votes_received_total` | counter | `result` = accepted, duplicate, rejected, shed, error | ingest |
| `vote_latency_seconds` | histogram | | ingest |
| `ingest_inflight` | gauge | | ingest |
| `votes_counted_total` | counter | | worker |
| `worker_batch_seconds` | histogram | | worker |
| `kafka_consumer_lag` | gauge | `partition` | worker (its own view; the dashboard uses the broker's `redpanda_kafka_max_offset` - `redpanda_kafka_consumer_group_committed_offset`, which stays right when a worker is stuck) |
| `leaderboard_snapshot_votes` | gauge | | aggregator |
| `leaderboard_lag_votes` | gauge | | aggregator |
| `leaderboard_lag_seconds` | gauge | | aggregator |
| `leaderboard_served_lag_seconds` | histogram | | aggregator (`lag_seconds` of every leaderboard response) |
| `aggregation_seconds` | histogram | | aggregator |
| `leaderboard_requests_total` | counter | `code` | aggregator |
| `leaderboard_latency_seconds` | histogram | | aggregator |
| `k6_votes_offered_total` | counter | | k6 (votes users want to send, without retries) |
| `k6_http_reqs_total` | counter | | k6 (actual requests, with retries) |
| `k6_leaderboard_ok_total`, `k6_leaderboard_timeout_total`, `k6_leaderboard_5xx_total` | counter | | k6 viewers (`scenarios/readers.js`), one sample per request so short bursts stay visible |

Container CPU, throttling and memory come from `infra/cgroup_exporter.py` (cAdvisor-compatible names; real cAdvisor fails on Docker Desktop with the containerd image store), Postgres connections from postgres-exporter.
