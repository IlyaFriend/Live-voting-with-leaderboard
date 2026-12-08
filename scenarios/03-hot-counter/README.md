# 03. One counter per contestant (hot key)

Decision we made instead: sharded counters `(contestant_id, shard)`, and workers that pre-aggregate a batch
before touching the counters. Lecture: L6 (hot keys, sharded counters).

## What breaks

With Zipf traffic a third of all votes go to contestant 1. If every vote is its own transaction and there is
one counter row per contestant, every worker that holds a vote for the favourite queues on the same row lock.

```mermaid
flowchart LR
    K[[Kafka, 8 partitions]] --> W1[worker 1] & W2[worker 2] & W8[worker 8]
    W1 -->|UPDATE n+1| R1[(counters: contestant 1)]
    W2 -->|waits for the lock| R1
    W8 -->|waits for the lock| R1
    style R1 fill:#fdd,stroke:red,stroke-width:2px
    linkStyle 4,5 stroke:red,stroke-width:2px
```

## How it was measured

`python3 scenarios/03-hot-counter/run.py`. For each run 100,000 votes are put into Kafka first, then 8 workers
start and drain them; throughput is votes divided by drain time, so the producer can't be the bottleneck.
`BATCH_SIZE=1` makes every vote a separate transaction (`INSERT vote` + `UPDATE counter` + commit).

## Recording

![](recording.gif)

Panels: votes stored per second (rows inserted into `votes`, read from Postgres), p99 time of one worker
transaction, CPU per container. Red lines mark each run. The stored-votes panel comes from Postgres rather than
from the workers' own counter because the workers are restarted for every run and Prometheus finds the new
containers a few seconds late, which would cut the start off each run. The table below is measured by the
script itself (the sum of the counters, polled every 0.25 s), not read off the graph.
On the CPU panel, the flat line of about 0.45 core before the last run is `dev_produce` filling the queue with
1.5M votes; it runs from the worker image, so it is drawn as `worker`.

## Numbers

| Shards | Batch | Votes/s | Mean transaction, ms |
|---|---|---|---|
| 1 | 1 | 4,857 | 1.03 |
| 4 | 1 | 6,061 | 0.90 |
| 16 | 1 | 6,220 | 0.90 |
| 64 | 1 | 5,283 | 0.84 |
| 1 | 500 | 142,894 | one batch of up to 500 |

The batching run drains a 1.5M-vote backlog (about 10 s) so that it lasts long enough to time. Details and an
earlier run on battery power: [results.md](results.md).

## Why

The hot row costs throughput in proportion to how long each transaction holds its lock. Here one counter per
contestant gives 4,900 votes/s against about 6,100 with four or more shards (the mean transaction goes from
0.90 to 1.03 ms while workers wait for the favourite's row). The same run on battery power, where commits are
slower, lost much more: 2,300 against 4,300 votes/s, mean transaction 1.9 ms against 1.2 ms. A hot key hurts
more as transactions get longer or more workers compete for the row.

From four shards on the limit is elsewhere: neither side is saturated (workers use about 3 of their 4 cores
without throttling, Postgres about 1.4 of 2), and each of the 8 workers handles one vote at a time, so 8
workers at about 1.3 ms per vote including the Kafka offset commit give roughly 6,000 votes/s. That is why 16
and 64 shards add nothing (the dip at 64 is within run-to-run noise).

Batching is the bigger lever: with 500 votes per transaction the worker adds up the batch in memory and
touches each counter row once, so even a single counter per contestant reaches about 143,000 votes/s, 29 times
the per-vote rate with one shard and 23 times the best sharded one. Sharding still matters when batches are
small (low traffic, or a latency target that forbids waiting for a full batch), and the read side pays for
it: the leaderboard sums N rows per contestant. The lock panel (`pg_waits.png`) is noisy because Prometheus
samples `pg_stat_activity` every 2 s and catches only some of the waits; the transaction time is the more
reliable signal.
