# 07. Failures during the voting window

Question 3 from the problem statement: what happens to throughput, lag and correctness when a component fails
during the window? Lectures: L4 (queue as a buffer), L5 (eventual consistency, replication).

Two runs: the ingest side (A) below, the counting and reading side (B) after it. Ack before the write, the
fourth ingest failure, has its own scenario: [06](../06-ack-before-write/).

## Ingest side (A)

`python3 scenarios/07-failures/run_a.py`: one timeline, three failures, then the invariant check. Votes go the
whole way, k6 → nginx → three ingest replicas → Kafka → workers → Postgres: a steady 1,000 votes/s (about half of
the ingest ceiling on this laptop), 5% of them re-sent by users who already voted. Clients time out after 2 s and
retry with exponential backoff and full jitter, up to 10 attempts. Output in [`a/`](a/).

| t | Failure | Comes back |
|---|---|---|
| 30 s | `kill -9` Redis (the dedup filter) | 30 s later |
| 90 s | `kill -9` Redpanda (the queue) | 30 s later |
| 180 s | `kill -9` one of the three ingest replicas | stays dead |

```mermaid
flowchart LR
    U[k6 users, 1000/s] --> N[nginx]
    N --> I1[ingest] & I2[ingest]
    N -.-x I3[ingest, killed]
    I1 & I2 -.->|EXISTS / SET, fail open| R[(Redis, down for 30 s)]
    I1 & I2 -->|produce, acks=all| K[[Kafka, down for 30 s]]
    K --> W[workers] --> PG[(Postgres)]
    style I3 fill:#fdd,stroke:red
    style R fill:#fdd,stroke:red
    style K fill:#fdd,stroke:red
```

![](a/recording.gif)

Panels: votes/s (offered, sent with retries, accepted, confirmed to users, counted), ingest outcomes
(accepted, duplicate, error), Kafka backlog. More in [`a/`](a/): ingest latency, requests in flight, CPU.

| Failure | What we saw | Why |
|---|---|---|
| Redis down | Users notice nothing: 986 votes/s confirmed against 989 before. Ingest fails open (1,010 Redis errors, each one skipped), so it stops catching repeats (0/s against 49/s before) and they go to Kafka. The workers' primary key drops them: nothing counted twice | Redis is only a filter in front of the real dedup. Defence in depth: the fast check can fail, the primary key in Postgres can't be skipped |
| Kafka down | Ingest acks nothing: 0 votes accepted in 30 s, 25,812 answers 503. Users retry with backoff; after Redpanda is back, confirmed votes are back to 90% within 24 s, with a burst of retries on top | A vote is acked only after `acks=all`. No queue, no promise: the user sees the outage and retries, instead of a 202 for a vote that is lost |
| Ingest replica killed | The requests in flight on it fail at once (nginx logs 35 resets) and are retried on the other two. 0 failed requests over the next 10 s | Ingest holds no state of its own: everything it knows is in Redis and Kafka, so any replica can take any vote |

Invariants after the run ([a/invariants.txt](a/invariants.txt)):

```
acked users: 189188, rows in votes: 189356, sum of counters: 189356
✅ nothing lost: 0 acked users missing from votes
✅ nothing double-counted: counters - votes = 0
✅ final result equals GROUP BY over votes
```

`votes` has 168 more rows than acked users. Those are votes whose write reached Kafka after ingest had already
given up on it (2 s timeout) and answered 503: the user retried and got 409, or gave up (237 users ran out of
attempts during the Kafka outage). Counted, but never promised. Kafka got 6,140 more messages than `votes` has
rows: repeats from the Redis outage and from those retries, dropped by the primary key.

What we had to fix to get here:
- **Ingest never recovered from a broker restart.** After an unclean Redpanda restart the idempotent producer's
  sequence numbers no longer matched the broker's, and every write failed at once with `OutOfOrderSequenceNumber`
  until ingest was restarted. Ingest now replaces its producer after such an error.
- **The broker acked from memory.** Redpanda in dev mode caches writes (`write_caching`), so `acks=all` means
  "in the broker's memory". A broker `kill -9` lost 43 acked votes: the last writes before the kill. Write
  caching is now off for the topic, set by `redpanda-init`. In production the answer is replication (L5), which
  one broker can't show.
- **The workers re-read the whole topic after the broker restart.** With `auto_offset_reset=earliest`, they
  started from the beginning of the topic and re-inserted votes of earlier runs. The run now trims the topic
  before it starts.

Things in the run that are not the failures themselves:
- `offered` goes above `sent` and k6 reports 40,782 dropped iterations: during the outages all 3,000 k6 virtual
  users are busy waiting in backoff, so k6 can't start new votes. They are users the load generator couldn't
  serve, not votes the system refused.
- About 20 s after the replica kill, one of the two remaining replicas stopped answering for about 14 s (no
  scrapes, no votes, low CPU), and the users' timeouts and retries show as a dip. Its event loop was blocked;
  we haven't found by what. Ingest writes every ack to a log on a macOS bind mount (0.3 ms per write against
  19 µs inside the container), which is one candidate.


## Counting and reading side (B)

`python3 scenarios/07-failures/run_b.py`: one timeline under a steady 3,000 votes/s and 100 leaderboard
reads/s, three failures, then the invariant check. Output in [`b/`](b/).

| t | Failure | Comes back |
|---|---|---|
| 30 s | `kill -9` one of the four counter-workers | stays dead |
| 75 s | the aggregator is killed | 15 s later |
| 130 s | `kill -9` Postgres | 30 s later |

```mermaid
flowchart LR
    P[votes, 3000/s] --> K[[Kafka]]
    K --> W1[worker] & W2[worker] & W3[worker]
    K -.-x W4[worker, killed]
    W1 & W2 & W3 --> PG[(Postgres, down for 30 s)]
    PG --> A[aggregator, down for 15 s] --> V[viewers]
    style W4 fill:#fdd,stroke:red
    style PG fill:#fdd,stroke:red
    style A fill:#fdd,stroke:red
```

![](b/recording.gif)

Panels: counted votes/s, Kafka backlog per partition (from the broker), leaderboard as viewers see it. The viewer line climbs over the first 10 to 15 s and falls
at the end because it is a rate over 15 s while k6 starts and stops; the request rate itself is constant.
More in [`b/`](b/): leaderboard lag, CPU, Postgres connections.

| Failure | What we saw | Why |
|---|---|---|
| Worker killed | A backlog of about 7,000 votes for about 10 s, then back to 0 | Kafka moves the dead worker's partitions to the other three. Its uncommitted batch is delivered again and the primary key drops the repeats |
| Aggregator down | For about 20 s viewers get no leaderboard: first 267 requests time out (most likely nginx still trying the dead container's address), then 1,221 get 502 until the restart. Counting goes on at full speed. After the restart the leaderboard is right within one interval | The read side holds no state of its own: the snapshot is rebuilt from `counters` |
| Postgres down | Counting stops, the backlog in Kafka grows to about 95,000 votes. Viewers keep getting 200 with the last snapshot, whose lag grows to about 33 s. After the restart the workers catch up at about 14,700 votes/s (10 s average) and the queue is empty within seconds | The queue holds the votes; workers retry the same batch and commit offsets only after the database commit. The leaderboard is stale but available, and says how stale (`lag_seconds`) |

Invariants after the run ([b/invariants.txt](b/invariants.txt)):

```
acked users: 660000, rows in votes: 660000, sum of counters: 660000
✅ nothing lost: 0 acked users missing from votes
✅ nothing double-counted: counters - votes = 0
✅ final result equals GROUP BY over votes
```

The run closes the voting window on the aggregator before the check, so `/results/final` is compared too.
Every acked vote is counted exactly once, including the batch in flight when Postgres was killed (rolled back,
redelivered) and the batch of the killed worker. One Postgres and one broker are single points of failure in
this prototype; in production both would be replicated (L5), which this run doesn't test.
