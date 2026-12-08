# 07. Failures during the voting window

Question 3 from the problem statement: what happens to throughput, lag and correctness when a component fails
during the window? Lectures: L4 (queue as a buffer), L5 (eventual consistency, replication).

The ingest side (Redis, Kafka, an ingest replica, ack before write) is A's part and goes in `run_a.py`.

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
