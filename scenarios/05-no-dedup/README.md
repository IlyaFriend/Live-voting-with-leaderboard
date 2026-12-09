# 05. No dedup

Bad decision: trust that every request is a new vote. Users double-tap, clients retry after a lost answer
(scenario [04](../04-retry-storm/)), and some people vote twice on purpose.

Decision we made instead: two layers. Ingest checks Redis (`voted:{user_id}`) and answers 409 to a repeat; the
worker inserts into `votes` with `ON CONFLICT (user_id) DO NOTHING` and adds to the counters only the rows it
inserted. Redis is fast but can fail open ([07](../07-failures/)); the primary key can't be skipped.
Lectures: L4 (at-least-once delivery needs idempotent consumers), L5.

## What breaks

```mermaid
flowchart LR
    U[user votes twice] --> I[ingest]
    I -.->|"DEDUP=off: no EXISTS check"| R[(Redis)]
    I -->|both votes| K[[Kafka]]
    K --> W[worker]
    W -->|"PK keeps the first"| V[(votes)]
    W -->|"IDEMPOTENT=false: +1 for both"| C[(counters)]
    C --> L[live leaderboard]
    linkStyle 1 stroke:red,stroke-width:3px;
    linkStyle 5 stroke:red,stroke-width:3px;
    style C fill:#fdd,stroke:red
```

## Method

`python3 scenarios/05-no-dedup/run.py`: three runs of the same load, 1,000 requests/s for 60 s through k6 →
nginx → ingest. 20% of the requests are a second vote from a user who already voted, for a contestant drawn
again from the same Zipf distribution. Output in [`a/`](a/), [`b/`](b/), [`c/`](c/).

| Run | Ingest | Worker |
|---|---|---|
| a | Redis dedup (ours) | primary key, counts only inserted rows (ours) |
| b | `DEDUP=off` | ours |
| c | `DEDUP=off` | `IDEMPOTENT=false`: counts every message |

## Recording

(b): ingest accepts every request, repeats included, and answers no 409.

![](b/recording.gif)

## Numbers

| | a: both layers | b: no Redis dedup | c: no dedup at all |
|---|---|---|---|
| Requests | 59,939 | 60,000 | 59,999 |
| Answered 409 by ingest | 12,105 | 0 | 0 |
| Messages in Kafka | 48,032 | 60,000 | 59,999 |
| Rows in `votes` (unique users) | 48,032 | 47,912 | 47,922 |
| Sum of counters (live leaderboard) | 48,032 | 47,912 | **59,999** |
| Counted twice | 0 | 0 | **12,077 (+25%)** |

- **(a)** Repeats stop at the door: Kafka gets exactly one message per user.
- **(b)** Without Redis, 25% more messages go through Kafka and the workers, and the primary key drops all of
  them. The result is still exact. This is the same as the Redis outage in [07](../07-failures/), made permanent.
  It costs throughput, not correctness.
- **(c)** Without either layer, the live leaderboard counts 12,077 votes that don't exist. The leader alone gets
  7,518 of them, the last contestants 9 to 19 each.

## Invariants

(a) and (b) pass ([a/invariants.txt](a/invariants.txt), [b/invariants.txt](b/invariants.txt)). (c), ❌ expected
([c/invariants.txt](c/invariants.txt)):

```
acked users: 47922, rows in votes: 47922, sum of counters: 59999
✅ nothing lost: 0 acked users missing from votes
❌ nothing double-counted: counters - votes = 12077, per contestant: {1: 7518, 2: 1954, 3: 800, ...}
✅ final result equals GROUP BY over votes
```

The final result is still right in (c), because `/results/final` is a `GROUP BY` over `votes`, not the
counters. The `votes` table with its primary key is the source of truth; the counters are a fast view of it for
the live leaderboard. Without the primary key the final would be wrong too.

## Why

Kafka delivers at least once, and clients send at least once: repeats are normal, not an exception. Dedup at
the edge (Redis) keeps them out of the queue and gives the user a clear 409, but it is a cache and can be
skipped. Correctness has to come from an idempotent write at the end: a unique key and counters that move only
when the row is new. Here the repeats picked contestants from the same distribution, so all counts grew by about
the same 25% and the ranking held. A user voting twice for the same contestant on purpose would push one
contestant only.
