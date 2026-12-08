# 09. A B-tree index under a write-heavy vote log (L3)

Lecture: L3 (storage engines: B-trees and LSM trees). This scenario measures a property of the storage we chose
and shows where an LSM store would fit better.

## Question

Every vote is an insert into `votes`, whose primary key `user_id` is what makes each vote count once. User ids
arrive in random order. How does the insert rate change as the table grows to the size of a real show
(5 to 10 million votes)?

```mermaid
flowchart LR
    subgraph B-tree["B-tree (Postgres): update in place"]
        I1[insert u_83f1] --> P1[random leaf page]
        I2[insert u_02aa] --> P2[another random leaf page]
        P1 & P2 -->|page not in memory| D[(read + write a page on disk)]
    end
    subgraph LSM["LSM tree (Cassandra, ScyllaDB, RocksDB)"]
        J1[insert u_83f1] --> M[memtable in RAM]
        J2[insert u_02aa] --> M
        M -->|flush, sequential| S[(sorted file)] -->|background| C[compaction]
    end
```

## How it was measured

`python3 scenarios/09-write-path-lsm/run.py` (a few minutes). 40 batches of 250,000 rows into a table with a
`text` primary key, one commit per batch, Postgres limited to 2 CPU / 2 GB with `shared_buffers = 512MB`.
Two key orders with the same length (32 characters) and the same work per row: random (`md5` of the id, like
real user ids) and sequential (a zero-padded counter).

## Result

![](chart.png)

Numbers: [results.md](results.md).

## Why

With sequential keys every insert goes to the rightmost leaf of the index, which is always in memory, so the
rate stays between 500,000 and 600,000 rows/s whatever the table size (the two dips are single slow batches).
With random keys every insert lands on a random leaf: 190,000 to 300,000 rows/s while
the index still fits in memory, on average 2.3 times slower than sequential. The dashed line marks where the
random-key index (520 MB at 6.75M rows) outgrows `shared_buffers`. From there most inserts need a page that is
no longer in Postgres' buffer cache, and the rate falls steadily to about a quarter of where it started:
70,000 rows/s at 10M rows, eight times slower than sequential keys at the same size.

Size alone is not the cause: the sequential-key index reaches 590 MB as well and keeps its speed, because it
only ever touches its last page. What hurts is writing to random places in a structure bigger than memory,
which is exactly what a primary key on random user ids does. A real show crosses that line during the voting
window. (That the missing pages are read from disk is our inference; we did not measure block reads.)

An LSM tree doesn't care about key order on the write path: inserts go to an in-memory memtable and a
sequential commit log, the memtable is flushed as a sorted file, and merging happens in background
compaction. That makes it the natural store for a vote log at this scale (Cassandra and ScyllaDB are LSM;
so is the segment log inside Kafka/Redpanda that already takes every vote first).

We still use Postgres for `votes` because the worker needs one transaction for "store the vote if it is new
and increment its counter". In Cassandra, "insert if not exists" is a lightweight transaction (Paxos, several
round trips) and counters are not idempotent, so exactly-once counting would need a different design: write
votes idempotently keyed by `user_id` (a repeat overwrites the same row) and count them in a separate step.
At our prototype scale the batching worker inserts far below the B-tree's limit; at 5M+ votes the chart shows
where that stops being true.
