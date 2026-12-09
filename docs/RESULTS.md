# Results

Measured on the demo laptop (M3 Pro, Docker VM 12 CPU / 8 GB) with the resource limits in `docker-compose.yml`,
except the RocksDB comparison in #9 part 2, which comes from A's run (raw data linked there). Each number links
to the scenario that produced it. A scenario folder has its run script, dashboard panels, a time-lapse GIF (#9
has charts instead) and, where votes are counted, the invariant check. Most numbers come from a single run and
can move between runs; the scenario READMEs say by how much where we know.

## Non-functional requirements

Targets from the [problem statement](../README.md#non-functional-requirements).

| Requirement | Target | Measured | Met? | Where |
|---|---|---|---|---|
| Ingestion throughput | ≥ 10,000 votes/s sustained, ≥ 30,000 peak | about 6,000 votes/s with every vote confirmed; at 8,000, 99.5% confirmed in time with p99 about 370 ms; peak not tested | no, about 60% of the target; ingest CPU is the most likely limit | [ceiling](../scenarios/ceiling/) |
| Acknowledgement latency | p99 ≤ 100 ms | 10 to 49 ms up to 6,000 votes/s, apart from one 10 s spike at 2,000 (p99 149 ms over that step); about 300 ms from 7,000 | yes up to 6,000 votes/s | [ceiling](../scenarios/ceiling/) |
| Leaderboard freshness | ≤ 2 s behind under peak load | p99 at most 1.86 s with `AGG_INTERVAL_MS` ≤ 1000 at 1,000 to 8,000 counted votes/s; up to 2.85 s with a 2 s interval | yes, with an interval of 1 s or less | [lag grid](../scenarios/lag-grid/) |
| Durability | an acknowledged vote is never lost | 660,000 acked = 660,000 stored through a killed worker, aggregator and Postgres, with votes written to Kafka directly; 1,434,555 acked = stored through ingest with no failure injected | yes for the counting side; Redis and Kafka failures not run yet (A) | [07](../scenarios/07-failures/), [ceiling](../scenarios/ceiling/) |
| Exactly-once counting | no vote counted twice | `SUM(counters)` = `count(*)` and the final result = `GROUP BY`, in both runs above | yes | [07](../scenarios/07-failures/), [ceiling](../scenarios/ceiling/) |
| Availability | ingestion keeps working when a worker or the aggregator fails | counting went on through both failures, and the leaderboard was unavailable for about 20 s while the aggregator was down. Ingest was not on the path in that run. Kafka sits between ingest and the workers, so ingest should not depend on them, but we did not measure it | yes for counting; reads have no replica | [07](../scenarios/07-failures/) |

## Questions the load test had to answer

1. One counter per contestant against N shards. With one vote per transaction, one counter row gives 4,900
   votes/s and four or more shards about 6,100, so the hot row costs about 20%, and more when commits are
   slower (2,300 against 4,300 on battery power). Past four shards the workers become the limit. Batching 500
   votes per transaction helps far more: 143,000 votes/s even with a single counter.
   [03-hot-counter](../scenarios/03-hot-counter/)
2. Leaderboard lag. The mean is about half the aggregation interval plus up to 0.5 s, and p99 about one
   interval plus 0.5 to 0.9 s, nearly independent of the vote rate. One aggregation takes 1 to 3 ms. The 2 s
   target holds up to a 1 s interval. [lag grid](../scenarios/lag-grid/)
3. Failures. A killed worker leaves about 7,000 votes of backlog for about 10 s. With the aggregator down,
   viewers get no leaderboard for about 20 s while counting goes on. With Postgres down for 30 s, about 95,000
   votes pile up in Kafka, viewers keep the last snapshot (lag up to 33 s) and the workers then catch up at
   about 14,700 votes/s. No vote was lost or counted twice. [07-failures](../scenarios/07-failures/)

## Ceiling

Votes go through the whole system (k6, nginx, ingest, Kafka, workers, Postgres) in steps from 1,000 to 8,000
votes/s. Every step up to 6,000 is flat: all votes confirmed, p99 under 50 ms, queue empty. From 7,000 latency
rises to about 300 ms. Ingest is the only service near its CPU limit there, while k6 is not throttled and the
workers keep up. 1,434,555 votes, invariants ✅. The ingest-side scenarios use 60% of the ceiling, about 3,600
votes/s, as their base load. Two problems on the ingest path found during this measurement are described in
its README. [ceiling](../scenarios/ceiling/)

B's scenarios write votes straight to Kafka (`dev_produce`) so that the counting side can be loaded past the
ingest ceiling; see the [scenarios README](../scenarios/README.md).

## Each decision and what happens without it

| Decision | Without it | Number | Scenario | Owner |
|---|---|---|---|---|
| Leaderboard from a snapshot rebuilt every interval | `count(*)` on every request | Postgres at its 2-core limit, almost every read times out, lag up to 5 s; back to normal about 11 s after switching back | [01](../scenarios/01-count-star/) | B |
| One loop refreshes the snapshot | a TTL cache where every miss runs its own `count(*)` | 1.7% of reads time out in waves of 14 to 26 s, up to 33 Postgres sessions busy | [02](../scenarios/02-ttl-cache-stampede/) | B |
| Batched writes and sharded counters | one counter row, one vote per transaction | 4,900 votes/s against 143,000 with batches of 500 | [03](../scenarios/03-hot-counter/) | B |
| Kafka between ingest and Postgres | synchronous DB write + client retries | not run yet | 04 | A |
| Dedup in Redis + primary key | `DEDUP=off`, `IDEMPOTENT=false` | not run yet | 05 | A |
| Ack only after the Kafka write | ack before the write, then kill ingest | not run yet | 06 | A |
| Kafka key = `user_id` | key = `contestant_id` (hot partition) | not run yet | 08 | A |
| Offsets committed after the DB commit, `ON CONFLICT DO NOTHING` | measured with failures injected | 660,000 acked = stored = counted through three failures | [07](../scenarios/07-failures/) | B |
| Postgres B-tree for votes | measured as a storage benchmark (L3) | random keys 2.3× slower than sequential, 8× at 10M rows; RocksDB writes 6.6× fewer bytes but is no faster with a uniqueness check | [09](../scenarios/09-write-path-lsm/) | A + B |

The failures on the ingest side (Redis, Kafka, one ingest replica) are A's and have not been run yet. The flags
and the load generator for them are in place.
