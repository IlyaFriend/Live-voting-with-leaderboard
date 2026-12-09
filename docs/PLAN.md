# Plan: what we show, who does what, today's schedule

Decisions agreed on 2026-12-08. Roles: A = Ilya, B = Bohdan.

## Idea

The defence is recorded: we capture the Grafana dashboard during each run and speed it up into a GIF or MP4.
It takes about 10 minutes. For each design decision in [ARCHITECTURE.md](ARCHITECTURE.md) we show what happens
without it. Anti-patterns live in the same codebase and are switched on by env flags
([contract](ARCHITECTURE.md#flags-env-vars-set-by-scenariosrunpy)), so each comparison changes exactly one thing.

Every scenario gets a Mermaid diagram with the broken path in red, a GIF of the dashboard with an annotation
at the moment the flag flips, the numbers, and the output of the invariant check (✅/❌).

## Scenarios

| # | Bad decision | What happens | Owner | Priority | Where |
|---|---|---|---|---|---|
| 1 | `count(*) GROUP BY` on every leaderboard request | Postgres at its CPU limit, almost every read times out, lag grows to 5 s (workers write in batches, so they degrade slowly). Recovers about 11 s after switching back. Done: [01-count-star](../scenarios/01-count-star/) | B | P1 | slides |
| 2 | "Fix" #1 with a TTL cache | Viewers mostly get cached answers, but every miss runs its own count(*): queued misses keep Postgres at its CPU limit in 14 to 26 s waves and 1.7% of reads time out. Done: [02-ttl-cache-stampede](../scenarios/02-ttl-cache-stampede/) | B | P2 | report |
| 3 | One counter per contestant | One row costs ~20% (4.9k vs 6.1k votes/s; 1.8x on battery, where commits are slower), 4+ shards hit the one-vote-at-a-time limit, batching reaches 143k. Done: [03-hot-counter](../scenarios/03-hot-counter/) | B | P1 | slides |
| 4 | Sync DB write + client retries without backoff | Metastable failure: after a 30 s ×3 spike users are back to 400 votes/s, but retries keep ~1,600 requests/s coming and almost nothing is confirmed for 102 s. (b) load shedding + backoff: 883 votes/s confirmed during the spike, normal 2 s after it; (c) the queue: all 1,200 votes/s confirmed, p99 12 ms. The sync path gets a simulated 12 ms commit. Done: [04-retry-storm](../scenarios/04-retry-storm/) | A | P1 | slides |
| 5 | No dedup: `DEDUP=off` + `IDEMPOTENT=false` (worker) | With 20% repeats: only `DEDUP=off`, the PK drops them all and the result is exact; with `IDEMPOTENT=false` too, the live leaderboard counts 25% more votes than there are users (the final stays exact: it is a `GROUP BY` over `votes`). Done: [05-no-dedup](../scenarios/05-no-dedup/) | A (+ worker flag from B) | P2 | report |
| 6 | Ack before the Kafka write + kill ingest | Acked votes disappear: a replica killed during a 1 s broker pause loses about 320 acked votes, while users see faster answers than with ack after write. The real design loses 0. Done: [06-ack-before-write](../scenarios/06-ack-before-write/) | A | P2 | report |
| 7 | Failures (see matrix) | | A + B | P1/P2 | slides + report |
| 8 | Kafka key = `contestant_id` | 70% of the votes in one partition; its worker counts 921 of 1,500 votes/s, the backlog reaches 67,564 and the leaderboard falls 65 s behind; users notice nothing. Done: [08-hot-partition](../scenarios/08-hot-partition/) | A | P2 | report |
| 9 | B-tree store for a write-heavy vote log (L3) | Part 1 (B): random `user_id` keys insert 2.3× slower than sequential ones, 8× at 10M rows once the index outgrows memory. Part 2 (A): the same vote stream into RocksDB (LSM) writes 6.6× fewer bytes, but with the "first write wins" check its insert rate also falls to Postgres' level by 5M rows. Done: [09-write-path-lsm](../scenarios/09-write-path-lsm/) | A + B | P2 | report |

Scenario #4 load profile: 1 min at 60% of the measured ceiling, then 30 s at ×3, then 3 min at 60%.
The main chart shows offered load, actual requests (with retries) and goodput.

Reading profile (for #1): viewers watch the leaderboard in the app, e.g. 50k viewers polling every 2 s.

## Failure matrix

| Kill | Expected | Proves | Owner | Priority |
|---|---|---|---|---|
| counter-worker mid-batch | Redelivery, the `ON CONFLICT` drops repeats, no double count. Done: [07](../scenarios/07-failures/) | Exactly-once | B | P1 |
| aggregator | `GET /leaderboard` times out, then returns 502, for about 20 s, and its metrics have a gap while it's down; ingest and counting go on. After restart the snapshot is rebuilt from `counters` within one interval. Done: [07](../scenarios/07-failures/) | Decoupling, stateless read side | B | P1 |
| Postgres for 30 s | Votes pile up in Kafka (about 95k), viewers get the last snapshot, workers retry and catch up. Done: [07](../scenarios/07-failures/) | Queue as a buffer | B | P2 |
| Redis | Users notice nothing, ingest fails open, repeats reach Kafka and the PK drops them, final is exact. Done: [07](../scenarios/07-failures/) | Defence in depth | A | P1 |
| one ingest replica | Only the requests in flight fail; clients retry on the other two. Done: [07](../scenarios/07-failures/) | Horizontal scaling | A | P2 |
| ingest with `ACK_MODE=before_write` | Acked votes lost (❌ expected). Done: [06](../scenarios/06-ack-before-write/) | Why ack after write | A | P2 |
| Kafka | Ingest returns 503 and never acks (0 accepted in 30 s), back to 90% within 24 s; one broker is a SPOF (production needs replication, L5). Done: [07](../scenarios/07-failures/) | The client sees the outage and retries; no vote is acked and then lost | A | P1 |

After every run `tools/check_invariants.py` checks:
1. every acked user is in `votes`: nothing lost. This is a subset check, because a vote can reach Kafka and
   then lose its 202 when ingest dies or the client times out. Wait for consumer lag 0 before checking;
2. `SUM(counters.n)` == `count(*) FROM votes`: nothing double-counted;
3. final result per contestant == `GROUP BY` over `votes`.

## Measurements

Measure the ceiling first: the max sustained rate of the correct system on the demo laptop (M3 Pro, Docker VM
12 CPU / 8 GB, resource limits in `docker-compose.yml`). Every scenario is defined in % of the ceiling.
Done ([ceiling](../scenarios/ceiling/)): about 6,000 votes/s through ingest, so 60% is about 3,600 votes/s; ingest
CPU is the most likely limit.

The CPU limits in compose add up to ~13.5 CPU on a 12-CPU VM, ~15.5 with 8 workers for #3. Limits are caps,
not reservations, but during the ceiling run watch the `CPU throttling` panel and the k6 container. If k6
itself is starved, lower the replicas or the limits before measuring anything.

Leaderboard lag ([done](../scenarios/lag-grid/)): `lag_votes` = acked − snapshot sum; `lag_seconds` = now − `counted_through` (min over
partitions of the last processed `ts`). Grid: `AGG_INTERVAL_MS` = 100, 500, 1000, 2000, 5000 × load
30/60/90%. Lag is recorded on every viewer response (50 req/s). Output: a heat map of p99 lag, and Postgres CPU against the interval (what freshness costs).

Hot counter: throughput and lock waits for N = 1, 4, 16, 64 with `BATCH_SIZE=1`, then `BATCH_SIZE=500`.

B-tree vs LSM (#9, part 2; part 1 is key order in Postgres alone, `scenarios/09-write-path-lsm/run.py`): a standalone benchmark outside the main pipeline (`tools/bench_lsm/`). Insert 5M unique votes
in random `user_id` order with a "first write wins" check (`INSERT … ON CONFLICT DO NOTHING` in Postgres vs
get-then-put in RocksDB), same batch sizes. Measure insert rate over time, bytes written to disk (write
amplification), size on disk, and the cost of a point lookup. Run it with no other load on the laptop.

## Defence (about 10 min, recorded)

| Min | Block | Who |
|---|---|---|
| 1 | Problem, load, architecture | both |
| 3.5 | Ingest and dedup: #4 (three runs), own failures (Redis, Kafka 503, ack before write) | A |
| 3.5 | Aggregation: #1, #3 (1 vs N), lag heat map, own failures (worker, aggregator, Postgres) | B |
| 1 | Invariant checks, conclusions | both |

Record Grafana in kiosk mode (`?kiosk`) with a fixed time range and speed it up 5 to 10 times:
`ffmpeg -i in.mov -filter:v "setpts=PTS/8" -an out.mp4`.

## Today

| Time | What | Who |
|---|---|---|
| 0:00-0:45 | Contract + skeleton (done) | both |
| 0:45-4:00 | P0 in own branches: correct system end to end, dashboard, checker | A / B |
| 4:00-4:30 | Integration, measure the ceiling, calibrate % | both |
| 4:30-7:00 | P1 scenarios + recordings | A / B |
| 7:00-8:30 | P2 if there's time, otherwise scenario READMEs | A / B |
| 8:30-10:00 | Results, report, slides | both |

At 7:00 P2 is frozen; after that, finishing the slides comes before any new scenario.

Branches: one per service or scenario (`feat/ingest`, `feat/worker`, `scenario/04-retry-storm`…), merged by PR,
so the history shows who did what.

## Ownership

| A | B |
|---|---|
| `services/ingest`, `load/` (k6), `infra/nginx.conf`, `tools/annotate.sh`, `tools/bench_lsm/`, `docker-compose.yml` | `services/worker`, `services/aggregator`, `infra/grafana`, `infra/prometheus.yml`, `tools/check_invariants.py` |
| Scenarios 4, 5, 6, 8, 9 part 2 (Postgres vs RocksDB); failures: Redis, ingest replica, Kafka | Scenarios 1, 2, 3, 9 part 1 (key order), lag grid; failures: worker, aggregator, Postgres |
