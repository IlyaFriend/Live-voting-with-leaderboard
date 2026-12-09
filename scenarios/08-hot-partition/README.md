# 08. Hot partition

Bad decision: key the Kafka messages by `contestant_id`. It looks natural (all votes for one contestant in one
place, in order), but votes follow Zipf: the leader gets about 60% of them.

Decision we made instead: key by `user_id`. The keys are spread evenly over the partitions, and all messages of
one user still land in one partition, in order. Counting doesn't need any order across users. Lectures: L4
(partitions and consumer groups), L6 (hot keys).

## What breaks

```mermaid
flowchart LR
    I[ingest] -->|"key = contestant_id"| P7[[partition 7: 70%]]
    I --> P0[[partition 0: 16%]]
    I --> PX[[partitions 1-6: 14%]]
    P7 --> W1[worker 1, at its CPU limit]
    P0 --> W2[worker 2]
    PX --> W3[workers 3, 4: mostly idle]
    linkStyle 0 stroke:red,stroke-width:3px;
    style P7 fill:#fdd,stroke:red
    style W1 fill:#fdd,stroke:red
```

A partition is read by one consumer of the group, so the hot partition gets one worker however many workers there
are. Adding workers doesn't help, and neither do more partitions.

## Method

`python3 scenarios/08-hot-partition/run.py`: two runs of the same load, 1,500 votes/s for 120 s through k6 →
nginx → ingest → Kafka (8 partitions) → 4 workers (0.5 CPU each), Zipf s=2. Output in [`user_id/`](user_id/) and
[`contestant_id/`](contestant_id/).

The workers write one vote per transaction (`BATCH_SIZE=1`) in both runs, so that one worker can take less than
the hot partition gets at a rate this laptop's ingest can produce. With batches of 500 one worker is much faster
(scenario [03](../03-hot-counter/)) and the hot partition would need a far higher rate to fall behind. At the
target load of 30,000 votes/s the hot partition would get about 20,000 votes/s on one consumer, whatever its
batch size.

## Recording

`contestant_id`: the backlog of partition 7 grows for the whole two minutes, while the others stay near 0.
Counting stays at about 920 votes/s against 1,500 offered and goes on for 73 s after the load stops.

![](contestant_id/recording.gif)

## Numbers

| | `user_id` (ours) | `contestant_id` |
|---|---|---|
| Share of the busiest partition | 12.6% | **70.1%** (partition 7) |
| Share of the quietest partition | 12.4% | 0.1% |
| Votes counted per second (load 1,500/s) | 1,472 | **921** |
| Largest backlog of one partition | 1,280 | **67,564** |
| Leaderboard lag, max | 11.6 s | **65 s** |
| Queue empty after the load stopped | 3 s | **73 s** |
| Client p99 | 473 ms | 190 ms |

- Partition 7 gets the leader's votes plus the contestants whose keys hash to the same partition. Partition 0
  gets 16%; the other six share 14%.
- The users notice nothing: ingest answers as soon as Kafka has the vote, and the queue absorbs the difference.
  Only the leaderboard falls behind, by more than a minute.
- Even with `user_id` the leaderboard lag reaches 11.6 s with this worker setup, although the backlog never
  passes 1,300 votes. With one vote per transaction a worker serves its two partitions unevenly, and the lag
  follows the partition that waits longest. The workers are near their limit at 1,500 votes/s in both runs;
  only with `contestant_id` does that limit hit one worker alone.

## Invariants

Both runs pass ([user_id/invariants.txt](user_id/invariants.txt),
[contestant_id/invariants.txt](contestant_id/invariants.txt)). A hot partition is slow, not wrong:

```
acked users: 179608, rows in votes: 179608, sum of counters: 179608
✅ nothing lost: 0 acked users missing from votes
✅ nothing double-counted: counters - votes = 0
✅ final result equals GROUP BY over votes
```

## Why

Kafka scales a consumer group by partitions, and a key decides the partition. A key with a skewed distribution
puts the skew into one partition, and so into one consumer. The key should be whatever spreads the load evenly
and still keeps the order that matters. Here that's the user: one user's votes stay in order, and nobody needs
the votes for one contestant in order. The same idea as the sharded counters in [03](../03-hot-counter/), one
level up.
