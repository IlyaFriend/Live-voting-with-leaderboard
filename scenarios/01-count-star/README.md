# 01. `count(*)` on every leaderboard request

Decision we made instead: the aggregator sums the counter shards once per interval into a snapshot kept in
memory, and every viewer gets that snapshot. Lecture: L5 (eventual consistency), L3 (cost of a full scan).

## What breaks

Each viewer request scans every vote. The table grows during the show, so every request gets slower, and
the scans compete for the same Postgres that the workers write to.

```mermaid
flowchart LR
    V[viewers, 300 req/s] --> N[nginx] --> A[aggregator]
    A -->|"count(*) GROUP BY<br/>over 2M+ rows, per request"| PG[(Postgres)]
    W[workers] -->|INSERT votes| PG
    style PG fill:#fdd,stroke:red,stroke-width:2px
    linkStyle 2 stroke:red,stroke-width:2px
```

## How it was measured

`python3 scenarios/01-count-star/run.py`. 2M votes preloaded (a show well under way), 2,000 new votes/s,
300 leaderboard requests/s from k6 with a 2 s client timeout. 60 s with the snapshot, 90 s with
`LEADERBOARD_MODE=count_star`, 90 s back on the snapshot. The load is scaled down from the 50,000 viewers in
the problem statement: 300 requests/s is already enough to saturate Postgres.

## Recording

![](recording.gif)

Panels: viewer requests by result (k6), CPU per container, leaderboard lag in seconds. The Postgres hump at the
very start is the tail of loading the 2M preloaded votes, before the measured phases begin. The viewer line climbs over the first 10 to 15 s and falls
at the end because it is a rate over 15 s while k6 starts and stops; the request rate itself is constant.

## Numbers

| | Snapshot | `count(*)` per request |
|---|---|---|
| Successful reads | 300/s | close to 0/s; almost every request times out after 2 s |
| Postgres CPU | under 0.1 core | 2 cores, its limit |
| Leaderboard lag | under 1.5 s | up to 5 s |
| Kafka backlog | 0 | up to 2,300 votes |
| Recovery after switching back | | about 11 s to 300 successful reads/s |

## Why

A scan over all votes costs O(votes) per request, and the request rate and the table both grow during the
show. The snapshot costs O(contestants × shards) once per interval, whatever the number of votes or viewers.
The workers slowed down but kept going (lag up to 5 s) because they write in batches; reads failed first.
About a minute into the bad phase Postgres CPU drops twice, for about 30 s in all, while reads keep timing out: the
aggregator reached its 256 MiB memory limit with thousands of requests pending, and in that window it sent
fewer queries. It did not restart; the explanation comes from its memory and CPU panels and was not measured
directly. Votes in this run go straight to Kafka, so it does not show ingest; with the queue between ingest
and Postgres, accepting votes should not depend on the read side, but that was not measured here.
