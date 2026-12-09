# Results

Measured on the demo laptop (M3 Pro, Docker VM 12 CPU / 8 GB) with the resource limits in `docker-compose.yml`,
except A's scenarios (04 to 08, the ingest side of 07 and the RocksDB comparison in #9 part 2), which come from
A's laptop (Docker VM 8 CPU), where ingest tops out at about 2,000 votes/s. Their base loads are set from that. Each number links
to the scenario that produced it. A scenario folder has its run script, dashboard panels, a time-lapse GIF (#9
has charts instead) and, where votes are counted, the invariant check. Most numbers come from a single run and
can move between runs; the scenario READMEs say by how much where we know.

## Non-functional requirements

Targets from the [problem statement](../README.md#non-functional-requirements).

| Requirement | Target | Measured | Met? | Where |
|---|---|---|---|---|
| Ingestion throughput | ≥ 10,000 votes/s sustained, ≥ 30,000 peak | about 6,000 votes/s inside the latency target; 7,000 all confirmed with p99 170 ms; at 8,000 ingest accepts about 7,200 and 8% time out; peak not tested | no, about 60% of the target; ingest CPU is the most likely limit | [ceiling](../scenarios/ceiling/) |
| Acknowledgement latency | p99 ≤ 100 ms | 8 to 41 ms up to 5,000 votes/s, 102 ms at the client (50 ms inside ingest) at 6,000; 170 ms at 7,000 | yes up to 6,000 votes/s, at the edge there | [ceiling](../scenarios/ceiling/) |
| Leaderboard freshness | ≤ 2 s behind under peak load | p99 at most 1.86 s with `AGG_INTERVAL_MS` ≤ 1000 at 1,000 to 8,000 counted votes/s; up to 2.85 s with a 2 s interval | yes, with an interval of 1 s or less | [lag grid](../scenarios/lag-grid/) |
| Durability | an acknowledged vote is never lost | 660,000 acked = 660,000 stored through a killed worker, aggregator and Postgres, with votes written to Kafka directly; 1,417,197 acked = stored through ingest with no failure injected; through ingest: 0 acked votes lost with Redis, Redpanda and an ingest replica killed in turn, and 0 with an ingest replica killed during a broker pause | yes. Two fixes were needed: Redpanda's dev-mode write caching lost 43 acked votes on a broker `kill -9`, and ingest could not write to Kafka after a broker restart until it was restarted | [07](../scenarios/07-failures/), [06](../scenarios/06-ack-before-write/), [ceiling](../scenarios/ceiling/) |
| Exactly-once counting | no vote counted twice | `SUM(counters)` = `count(*)` and the final result = `GROUP BY`, in all the runs above; with 20% repeat votes and Redis dedup off, the primary key drops every repeat | yes | [07](../scenarios/07-failures/), [ceiling](../scenarios/ceiling/) |
| Availability | ingestion keeps working when a worker or the aggregator fails | counting went on through both failures, and the leaderboard was unavailable for about 20 s while the aggregator was down. On the ingest side, users noticed nothing with Redis down (986 against 989 votes/s confirmed) or with one of three ingest replicas killed. With Kafka down, ingest answers 503 and acks nothing for 30 s, and is back to 90% within 24 s | yes, except a Kafka outage, which stops voting (one broker, no replication); reads have no replica | [07](../scenarios/07-failures/) |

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
   about 14,700 votes/s. On the ingest side, Redis down costs nothing visible (ingest fails open and the
   primary key drops the repeats), Kafka down stops voting with 503 and no false ack, and one ingest replica
   down fails only the requests in flight. No vote was lost or counted twice. [07-failures](../scenarios/07-failures/)

## Ceiling

Votes go through the whole system (k6, nginx, ingest, Kafka, workers, Postgres) in steps from 1,000 to 8,000
votes/s. Every step up to 6,000 is flat: all votes confirmed, queue empty, p99 inside ingest at most 50 ms
(102 ms at the client at 6,000). At 7,000 every vote is still confirmed with p99 170 ms, and ingest is the only
service near its CPU limit while k6 is barely throttled and the workers keep up; at 8,000 8% time out.
1,417,197 votes, invariants ✅. On A's laptop the same path tops out at about 2,000 votes/s, so
A's scenarios run at 400 to 1,500 votes/s, with the reason given in each README. Two problems on the ingest path found during this measurement are described in
its README. [ceiling](../scenarios/ceiling/)

B's scenarios write votes straight to Kafka (`dev_produce`) so that the counting side can be loaded past the
ingest ceiling; see the [scenarios README](../scenarios/README.md).

## Each decision and what happens without it

| Decision | Without it | Number | Scenario | Owner |
|---|---|---|---|---|
| Leaderboard from a snapshot rebuilt every interval | `count(*)` on every request | Postgres at its 2-core limit, almost every read times out, lag up to 5 s; back to normal about 11 s after switching back | [01](../scenarios/01-count-star/) | B |
| One loop refreshes the snapshot | a TTL cache where every miss runs its own `count(*)` | 1.7% of reads time out in waves of 14 to 26 s, up to 33 Postgres sessions busy | [02](../scenarios/02-ttl-cache-stampede/) | B |
| Batched writes and sharded counters | one counter row, one vote per transaction | 4,900 votes/s against 143,000 with batches of 500 | [03](../scenarios/03-hot-counter/) | B |
| Kafka between ingest and Postgres | synchronous DB write + client retries without backoff | after a 30 s ×3 spike, 34 votes/s confirmed during it and 102 s to recover, against 1,192 votes/s and 2 s with the queue; load shedding + backoff on the sync path: 883 votes/s, 2 s | [04](../scenarios/04-retry-storm/) | A |
| Dedup in Redis + primary key | `DEDUP=off`, then also `IDEMPOTENT=false` | with 20% repeat votes: without Redis, 25% more messages through Kafka and still exact; without both, the live leaderboard counts 12,077 votes that don't exist (+25%). The final stays exact because it is a `GROUP BY` over `votes` | [05](../scenarios/05-no-dedup/) | A |
| Ack only after the Kafka write | ack before the write, then kill ingest | about 320 acked votes lost per killed replica (286 to 335 over three runs), against 0; clients see lower latency with the bad design | [06](../scenarios/06-ack-before-write/) | A |
| Kafka key = `user_id` | key = `contestant_id` (hot partition) | one partition gets 70% of the votes; counting stays at 921 of 1,500 votes/s, the backlog reaches 67,564 and the leaderboard falls 65 s behind | [08](../scenarios/08-hot-partition/) | A |
| Offsets committed after the DB commit, `ON CONFLICT DO NOTHING` | measured with failures injected | 660,000 acked = stored = counted through three failures | [07](../scenarios/07-failures/) | B |
| Postgres B-tree for votes | measured as a storage benchmark (L3) | random keys 2.3× slower than sequential, 8× at 10M rows; RocksDB writes 6.6× fewer bytes but is no faster with a uniqueness check | [09](../scenarios/09-write-path-lsm/) | A + B |

The failures on the ingest side (Redis, Kafka, one ingest replica) are in [07](../scenarios/07-failures/) and ack
before write in [06](../scenarios/06-ack-before-write/).
