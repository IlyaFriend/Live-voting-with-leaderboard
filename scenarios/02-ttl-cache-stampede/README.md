# 02. "Fixing" #1 with a TTL cache

Decision we made instead: a snapshot rebuilt by one background loop, so there is exactly one aggregation
query per interval no matter how many viewers there are. Lecture: L5.

## What breaks

The cache keeps the `count(*)` result for 10 s with no lock around the refresh. When it expires, every viewer
request that arrives before the first refresh finishes runs its own `count(*)`, queued on the aggregator's
pool of 20 connections.

```mermaid
sequenceDiagram
    participant V as 300 viewers/s
    participant A as aggregator (TTL cache)
    participant PG as Postgres
    Note over A: cache expires
    V->>A: GET /leaderboard (miss)
    A->>PG: count(*) GROUP BY
    V->>A: GET /leaderboard (miss)
    A->>PG: count(*) GROUP BY
    V->>A: ... hundreds more misses
    A->>PG: hundreds of count(*) at once
    Note over PG: CPU at the limit until they finish
```

## How it was measured

`python3 scenarios/02-ttl-cache-stampede/run.py`: the same load as #1, `LEADERBOARD_MODE=ttl_cache`,
`CACHE_TTL_S=10`.

## Recording

![](recording.gif)

Panels: viewer requests by result (k6), CPU per container, leaderboard lag in seconds. The viewer line climbs over the first 10 to 15 s and falls
at the end because it is a rate over 15 s while k6 starts and stops; the request rate itself is constant.

## Numbers

| | Snapshot | TTL cache |
|---|---|---|
| Successful reads | 300/s | 260 to 300/s, dips when the cache refreshes |
| Reads timed out (2 s) | 0 | 468 of about 26,700 in the 90 s phase (1.7%), in three bursts |
| Server latency p50 / p99 | ~0 / ~0 | ~0 / 10 s and more (the top histogram bucket) |
| Postgres | 1 to 2 active sessions | up to 33 active sessions in three waves of 14 to 26 s, CPU at its 2-core limit |
| Leaderboard lag | 0.6 s typical, up to 1.1 s | up to 2.6 s |
| Kafka backlog | 0 | up to 3,000 votes during a wave |

## Why

Most viewers barely notice: the median request is a cache hit and takes no time. The unlucky ones arrive just
after an expiry and wait behind the queue of misses: 1.7% of requests timed out, all of them in the three
bursts. Postgres carries the cost. The
first refresh after an expiry is slow, and every request that arrived meanwhile has already decided to run its
own query, so a queue of misses forms behind the 20-connection pool and keeps up to 33 sessions busy for
14 to 26 s. Each of them refreshes the cache when it finishes, which keeps the entry fresh for new viewers and
postpones the next expiry: over 90 s there were three long waves instead of nine short ones (two in an
earlier run).

The expensive query still runs, now in bursts sized by the number of concurrent misses, and its cost grows
with the number of votes, so later in the show this turns back into #1. A single refresher (the snapshot
loop) runs it once per interval. The 5xx at the start and end of the bad phase are the aggregator being
recreated with a new flag; the Postgres hump at the very start is the tail of the 2M-vote preload.
