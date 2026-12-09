# Ceiling: how many votes per second the correct system takes

The highest rate the system sustains on the demo laptop with every decision in place and votes coming in over
HTTP, the way users send them. The ingest-side scenarios are defined in % of this number. Lecture: L1 (describing
load and performance).

## How it was measured

`python3 scenarios/ceiling/run.py` (about 10 minutes). k6 (`load/vote.js`, `PROFILE=steady`) sends Zipf votes
from unique users through nginx to the three ingest replicas, then Kafka, the four workers and Postgres. The rate
goes up in 40 s steps from 1,000 to 8,000 votes/s with client retries off (`RETRY=none`), so every failure
counts. Server-side numbers are averaged over the last 30 s of each step's load. Between steps the script waits
until ingest holds no requests and the queue is empty. Redpanda runs with write caching off, so it acks a vote
only after writing it to disk.

```mermaid
flowchart LR
    K6[k6, 3 CPU] --> N[nginx, 1 CPU] --> I["ingest ×3<br/>0.75 CPU each"] --> Q[[Kafka]] --> W["workers ×4<br/>0.5 CPU each"] --> PG[(Postgres, 2 CPU)]
    style I fill:#fdd,stroke:red
```

## Result

![](chart.png)

![](recording.gif)

The GIF shows votes per second (offered, actual requests, accepted, counted), ingest latency at the server
(p50, p99) and CPU per container. Each red line starts the next step; the dips between steps are k6 restarting.
Other panels: [requests held by ingest](ingest_inflight.png), [CPU throttling](throttling.png),
[Kafka backlog](kafka_lag.png).

| Offered, votes/s | Confirmed in time/s | Timed out | Not started by k6 | p99 at the client | p99 inside ingest | Stored/s | Ingest CPU (limit 2.25) |
|---|---|---|---|---|---|---|---|
| 1,000 | 1,000 | 0 | 0 | 8 ms | 10 ms | 1,003 | 0.43 |
| 2,000 | 2,000 | 0 | 0 | 9 ms | 10 ms | 2,016 | 0.72 |
| 3,000 | 3,000 | 0 | 0 | 11 ms | 10 ms | 2,983 | 1.02 |
| 4,000 | 4,000 | 0 | 0 | 18 ms | 21 ms | 4,054 | 1.30 |
| 5,000 | 5,000 | 0 | 0 | 41 ms | 44 ms | 4,956 | 1.60 |
| 6,000 | 6,000 | 0 | 0 | 102 ms | 50 ms | 6,022 | 1.79 |
| 7,000 | 7,000 | 0 | 0 | 170 ms | 229 ms | 7,129 | 2.00 |
| 8,000 | 7,221 | 23,672 | 7,492 | 2,000 ms | 479 ms | 7,160 | 2.13 |

All columns, including CPU of the other services and k6 throttling: [results.md](results.md). Invariants after
the run ([invariants.txt](invariants.txt)): 1,417,197 acked = stored = counted, and the final result equals
`GROUP BY`. The script's own check ran a little too early and failed the last comparison: after the 8,000 step
about 60 requests that clients had already given up on were still on their way to ingest, so the final result
and the `GROUP BY` were read at different counts. The file above is the same check run again once they had
landed. Nothing was lost or counted twice in either check. `run.py` now waits until ingest has held no
requests for 5 s, not for a single zero sample.

The ceiling is about 6,000 votes/s: every vote confirmed, p99 inside ingest 50 ms and at the client 102 ms,
right at the 100 ms target. 60% of it, the base load for the ingest-side scenarios, is about 3,600 votes/s. Each
step is a single 40 s run.

## Why

Up to 6,000 votes/s each step is flat. Everything offered is accepted and stored within the same second, and
ingest holds at most 168 requests at a time. Between 5,000 and 6,000 the p99 at the client doubles while the
one inside ingest barely moves, so the extra wait is most likely in front of ingest, in nginx or the connection
queue. We did not measure where.

At 7,000 every vote is still confirmed, but p99 is 170 ms at the client and 229 ms inside ingest. At 8,000 ingest
holds up to 1,264 requests at once, 23,672 votes (8%) time out after 2 s and k6 could not start another 7,492
because all its virtual users were waiting. Ingest still accepts about 7,200 votes/s; that is what it can do.

Ingest is the most likely limit. At 7,000 it uses 2.00 of its 2.25 cores and is the only service near its cap;
the workers use about 1.0 of 2, Postgres 0.5 of 2, Redpanda 0.3 of 1 and nginx 0.4 of 1. k6 was barely throttled
at that step (0.02 s/s), so the load generator did not hold it back. Each ingest replica is one Python process
capped at 0.75 of a core. The workers kept up at every step, and the queue was empty a second or two after each
one.

The problem statement asks for 10,000 votes/s sustained. On this laptop, with these limits, the system takes
about 60% of that. The counting side has room to spare: with votes written straight to Kafka the workers count
8,000 votes/s in the [lag grid](../lag-grid/) and 143,000 with batches in [#3](../03-hot-counter/). More ingest
replicas or more CPU per replica would be the next thing to try; we have not tried it.

An earlier run of this scenario, before Redpanda's write caching was turned off and before the Redis pool fix
below, gave the same ceiling: 6,000 votes/s with p99 49 ms, 6,899 confirmed of 7,000. It also had a 10 s spike
to 149 ms at 2,000 votes/s that this run does not show, so we take it for a one-off.

## Found while measuring

Two problems on the ingest path showed up only under this load. Ingest and nginx are A's, so both are written
down here for A.

1. In an earlier run nginx answered about 27,000 requests with 502 within one minute. uvicorn closes idle
   keep-alive connections after 5 s and nginx keeps them for 60 s, so nginx reused a connection uvicorn had
   just closed, got a reset and marked that ingest replica failed for 10 s. With all three replicas marked, it
   answered 502 straight away. Fixed in `docker-compose.yml`: ingest and the aggregator now run uvicorn with
   `--timeout-keep-alive 75`, and nginx logged no errors in the run above.
2. At 7,000 and 8,000 votes/s ingest logged "redis down, skipping it for 1.0 s: Too many connections" 88 times.
   Its Redis pool has 200 connections per replica. When all of them are busy, redis-py raises a
   `ConnectionError`, and ingest takes that for Redis being down and skips Redis for a second. No vote is
   counted twice, because the `votes` primary key drops repeats (invariants ✅), but for that second the
   duplicate check is off and `stats:acked_total` misses the votes it accepts. A blocking pool removes the
   error, but in our one test run with it ingest held up to 2,500 requests under overload against 1,400 in the
   run before. A has since made ingest fail open for that one call without marking Redis down; the run above
   logged no Redis errors.
