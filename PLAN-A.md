# Plan for A: ingest, load generator, write-path scenarios

Scope from [docs/PLAN.md](docs/PLAN.md#ownership): `services/ingest`, `load/vote.js`, `infra/nginx.conf`,
`docker-compose.yml`, `tools/annotate.sh`, `tools/bench_lsm/`; scenarios 4, 5, 6, 8, 9; failures Redis, ingest
replica, Kafka. The contract in [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md#contract) is fixed: change it only by
agreement with B.

Order follows the priorities: P0 (working system) → P1 (slides) → P2 (report). One branch per step group.

## P0. Correct system end to end

### 1. Ingest API — branch `feat/ingest`

- [x] Startup (FastAPI `lifespan`): `AIOKafkaProducer` with `acks="all"`, `enable_idempotence=True`,
      `linger_ms=5` (small batches raise throughput); async Redis client with `socket_timeout` 0.5 s (50 ms gave false timeouts under load).
- [x] Body: `{user_id: str, contestant_id: int}` (parsed by hand, so errors are 400, not FastAPI's 422); malformed or `contestant_id ∉ 1..CONTESTANTS` → 400.
- [x] `VOTING_OPEN=false` → 403.
- [x] Dedup rule: `EXISTS voted:{user_id}` → 409; `send_and_wait` to `votes` → `SET voted:{user_id} 1` → 202
      `{"vote_id"}`. Message key per `KAFKA_KEY`, value `{vote_id, user_id, contestant_id, ts}`.
- [x] Kafka error or timeout → 503, no ack, no `SET`.
- [x] **Redis errors fail open**: if `EXISTS`/`SET`/`INCR` fails, skip it and continue. The `votes` primary key
      drops the duplicates. This is what the "kill Redis" failure has to show.
- [x] After each 202: append `user_id,contestant_id` to `/acks/<hostname>.log` (line-buffered), `INCR stats:acked_total`.
- [x] Metrics: `votes_received_total{result}`, `vote_latency_seconds`, `ingest_inflight`.
- [x] Smoke test: `curl` a vote → 202; same user → 409; bad contestant → 400; message visible with
      `docker compose exec redpanda rpk topic consume votes -n 1`.

### 2. Load generator — branch `feat/k6`

- [x] Unique user ids per run: `u-${RUN_ID}-${iterationInTest}`, so reruns don't collide with old `voted:` keys.
- [x] Zipf choice of contestant: precomputed CDF over `1..CONTESTANTS`, exponent `ZIPF_S` (default ~1.2,
      top 2–3 get most votes). Print the resulting shares once in `setup()` to check them.
- [x] `PROFILE`: `steady` (constant-arrival-rate `RATE`), `spike` (ramping-arrival-rate: 1 min at `RATE`,
      30 s at ×3, 3 min at `RATE`), `readers` (`READERS` users polling `GET /leaderboard` every 2 s).
- [x] `RETRY`: `none` | `immediate` | `backoff` (exponential with full jitter, honours `Retry-After`, max attempts);
      `TIMEOUT_MS` per request. 409 counts as success, 4xx other than 429 is not retried.
- [x] `DUP_SHARE`: share of votes resent by an already-voted user (needed for #5).
- [x] Metrics: `votes_offered` once per logical vote, plus k6 built-ins; check they reach Prometheus.

### 3. Integration with B

- [ ] With B's worker and aggregator merged: `docker compose up -d --build`, 1 min steady run, B's
      `check_invariants.py` all ✅.
- [ ] Measure the ceiling together: raise `RATE` until p99 or errors break; watch CPU throttling and the k6
      container. Every scenario below is in % of this number.

## P1. Slides

### 4. Scenario #4 retry storm (L4: the queue as a buffer) — branch `scenario/04-retry-storm`

- [x] `WRITE_MODE=sync_db`: asyncpg pool (small, e.g. 10), one transaction `INSERT votes … ON CONFLICT DO NOTHING`
      + counter shard upsert, then 202. No Kafka.
- [x] `MAX_INFLIGHT=N`: counter of in-flight requests; over the limit → 429 + `Retry-After: 1`.
- [x] Three runs with `PROFILE=spike`:
      (a) `sync_db` + `RETRY=immediate` + short `TIMEOUT_MS` → system does not recover after the spike;
      (b) `sync_db` + `MAX_INFLIGHT` + `RETRY=backoff` → recovers;
      (c) default `queue` → absorbs the spike.
- [x] Chart: offered load vs actual requests vs goodput. If (a) recovers anyway, shorten `TIMEOUT_MS` or the
      pool size until it doesn't, and write down why.
- [x] `scenarios/04-retry-storm/run.py` + `README.md`, recordings.

### 5. Own failures (part of #7) — branch `scenario/07-failures-a`

- [x] Kill Redis during a steady run: ingest keeps returning 202, duplicates reach Kafka, final count exact.
- [x] Stop Redpanda for 30 s: ingest returns 503, k6 retries, nothing acked is lost; recovery after restart.
- [x] Scripts, annotations, invariant output, recordings: `scenarios/07-failures/run_a.py`, README section A.

## P2. Report

### 6. Scenario #6 ack before write — `scenario/06-ack-before-write`

- [x] `ACK_MODE=before_write`: return 202, produce in a background task.
- [x] `docker kill` one ingest replica mid-run → checker shows acked users missing from `votes` (❌ expected):
      `scenarios/06-ack-before-write/`.

### 7. Scenario #5 no dedup — `scenario/05-no-dedup`

- [x] `DEDUP=off` with `DUP_SHARE>0`: final still exact (PK). Then also B's `IDEMPOTENT=false`: counters > unique
      users (the final from `votes` stays exact). `scenarios/05-no-dedup/`.

### 8. Scenario #8 hot partition — `scenario/08-hot-partition`

- [x] `KAFKA_KEY=contestant_id`: per-partition `kafka_consumer_lag` (B's metric) shows one partition behind.
      `scenarios/08-hot-partition/`.

### 9. Kill one ingest replica — part of `scenario/07-failures-a`

- [x] Short burst of errors, nginx routes to the other two. Only the requests in flight fail; no
      `proxy_next_upstream` change needed.

### 10. Scenario #9 B-tree vs LSM (L3) — `scenario/09-btree-vs-lsm`

- [x] `tools/bench_lsm/`: Python script, 5M unique `user_id` in random order, "first write wins":
      Postgres `INSERT … ON CONFLICT DO NOTHING` vs RocksDB (`rocksdict`) get-then-put, same batch sizes.
- [ ] Measure insert rate over time, bytes written (`pg_stat_wal` / RocksDB statistics), size on disk,
      point lookup latency. Chart + README.

## Defence and report

- [ ] 3.5 min block: #4 (three runs), Redis, Kafka 503, ack before write.
- [ ] Report sections: write-path architecture, #4, #5, #6, #8, #9, own failures.

## Depends on B

| Need | For |
|---|---|
| worker consuming `votes` and writing Postgres | end-to-end test (step 3) |
| `tools/check_invariants.py` | every scenario |
| `kafka_consumer_lag{partition}` | #8, Kafka failure |
| `IDEMPOTENT=false` in the worker | #5 |
