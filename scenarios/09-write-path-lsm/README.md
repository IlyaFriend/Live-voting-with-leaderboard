# 09. A B-tree store under a write-heavy vote log (L3)

Lecture: L3 (storage engines: B-trees and LSM trees). This scenario measures a property of the storage we chose
and checks where an LSM store would do better. Two parts:

- Part 1 (B): random vs sequential keys in Postgres, as the table grows to 10M rows.
- Part 2 (A): the same vote stream into Postgres and into RocksDB, an LSM store.

## Question

Every vote is an insert into `votes`, whose primary key `user_id` is what makes each vote count once. User ids
arrive in random order. How does the insert rate change as the table grows to the size of a real show
(5 to 10 million votes)? Would an LSM store do better?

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

## Part 1: key order in Postgres (B)

### How it was measured

`python3 scenarios/09-write-path-lsm/run.py` (a few minutes). 40 batches of 250,000 rows into a table with a
`text` primary key, one commit per batch, Postgres limited to 2 CPU / 2 GB with `shared_buffers = 512MB`.
Two key orders with the same length (32 characters) and the same work per row: random (`md5` of the id, like
real user ids) and sequential (a zero-padded counter).

### Result

![](chart.png)

Numbers: [results.md](results.md).

### Why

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

## Part 2: Postgres vs RocksDB (A)

### How it was measured

`docker compose --profile bench run --rm bench-lsm` ([tools/bench_lsm/bench.py](../../tools/bench_lsm/bench.py)).
Both engines get the same stream: 5M votes with random 17-character user ids, 5% of them re-sent by a user who
already voted, in batches of 1,000 with "first write wins". Postgres runs
`INSERT … ON CONFLICT (user_id) DO NOTHING`; RocksDB reads the batch's keys first (multi-get) and writes only
the new ones. Every batch is fsynced in both engines. The container gets 2 CPU / 2 GB, like Postgres. One run by A;
raw data: [results/bench_lsm_5000000.json](../../results/bench_lsm_5000000.json).

### Result

| | Postgres (B-tree) | RocksDB (LSM) |
|---|---|---|
| Rows stored | 4,761,615 | 4,761,615 |
| Insert time | 108 s | 71 s |
| Average rate | 46,000 rows/s | 70,000 rows/s |
| Rate, first 10% → last 10% of the run | 61,000 → 35,000 rows/s | 139,000 → 40,000 rows/s |
| Written to disk | 2,030 MiB | 306 MiB |
| Write amplification (written / 21 bytes of key + value per row) | 21.3 | 3.2 |
| Size on disk | 481 MiB | 78 MiB |
| Point lookup p50 / p99 | 115 / 470 µs | 8 / 23 µs |

### Why

RocksDB writes 6.6 times fewer bytes for the same votes and its files are 6.2 times smaller. An LSM tree writes
each vote to its log once and rewrites it in sorted files a few times during compaction. Postgres writes the
WAL (with a full copy of each page the first time it changes after a checkpoint), then whole 8 KB heap and
index pages, for a few bytes of change.

The insert rate is a different story. RocksDB starts 2.3 times faster, but by 5M rows it is level with Postgres
at about 40,000 rows/s. "First write wins" turns every insert into a read first, and in an LSM a key that is
not there yet has to be checked against the memtable and the sorted files on disk, which multiply as the data
grows. That is our inference: the benchmark does not measure where the time goes, and compaction runs on the
same CPUs. An LSM's write advantage comes from blind writes; a uniqueness check gives much of it back. (Bloom
filters, not configured in this benchmark, are the usual way to make those misses cheap.)

Postgres' rate falls in this run too, from about 62,000 to 45,000 rows/s by 1.2M rows, even though its table
and index together (481 MiB) stay under `shared_buffers`. Part 1's explanation, an index outgrowing memory,
does not cover this drop, and we did not measure its cause.

How far to trust the comparison:

- Bytes written are counted differently: Postgres from `pg_stat_wal` + `pg_stat_io`, RocksDB from
  `/proc/self/io` of the benchmark process.
- The Python client shares the 2 CPUs with embedded RocksDB, while Postgres has its own 2 CPUs.
- Postgres lookups include a network round trip to its container, so only the RocksDB numbers are pure engine
  time.
- One run each; the numbers can move between runs.
- Per-row rates are not comparable between part 1 and part 2: 250,000 rows per commit there, 1,000 per fsynced
  commit here.

## What it means for our design

An LSM tree takes blind writes in any key order: inserts go to an in-memory memtable and a sequential commit
log, the memtable is flushed as a sorted file, and merging happens in background compaction. That suits an
append-only log, and the segment log inside Kafka/Redpanda that takes every vote first works the same way.
Part 2 shows the catch for votes: each one must be checked against an earlier vote by the same user, and that
read costs an LSM most of its speed advantage at 5M rows. What it keeps is 6 to 7 times less disk traffic and
space.

We still use Postgres for `votes` because the worker needs one transaction for "store the vote if it is new
and increment its counter". In Cassandra, "insert if not exists" is a lightweight transaction (Paxos, several
round trips) and counters are not idempotent, so exactly-once counting would need a different design: write
votes idempotently keyed by `user_id` (a repeat overwrites the same row) and count them in a separate step.
At our prototype scale the batching worker inserts far below the B-tree's limit; at 5M+ votes part 1 shows
where that stops being true.
