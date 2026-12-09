# 06. Ack before the write

Bad decision: ingest answers `202 Accepted` first and writes the vote to Kafka in the background
(`ACK_MODE=before_write`). It looks faster, and in a normal run nothing looks wrong.

Decision we made instead: answer only after Kafka has confirmed the write with `acks=all` (`ACK_MODE=after_write`).
If the write fails, the user gets 503 and retries. Lectures: L4 (the queue is the durable point), L5 (what an
acknowledgement promises).

## What breaks

```mermaid
flowchart LR
    U[user] -->|POST /vote| I[ingest replica]
    I -->|202 Accepted| U
    I -.->|produce, in background| K[[Kafka]]
    K --> W[workers] --> PG[(Postgres)]
    linkStyle 2 stroke:red,stroke-width:3px;
    style I fill:#fdd,stroke:red
```

The user has the 202 and won't retry. If the replica dies while the write is still in its memory, the vote is gone
and nothing in the system knows about it.

## Method

`python3 scenarios/06-ack-before-write/run.py` runs the same timeline twice, once per mode. Steady 1,000 votes/s
through k6 → nginx → three ingest replicas, clients retry with backoff on errors and timeouts.

| t | Event |
|---|---|
| 30 s | `docker pause` Redpanda: a broker hiccup, writes wait but nothing fails |
| 31 s | `kill -9` one of the three ingest replicas, with about 1 s of its votes waiting for the broker |
| 31.5 s | `docker unpause` Redpanda |

The pause is shorter than ingest's 2 s Kafka timeout, so on its own it loses nothing: the kill is the only thing
that can lose a vote. Output in [`after_write/`](after_write/) and [`before_write/`](before_write/).

## Recording

`before_write`: the users' line (confirmed) stays flat at 1,000/s, while the counted line dips at the kill and
never makes up for it.

![](before_write/recording.gif)

`after_write`: the kill shows up for the users as slower answers and a few failed requests, which they retry.

![](after_write/recording.gif)

## Numbers

| | `after_write` (ours) | `before_write` |
|---|---|---|
| Votes confirmed to users | 74,048 | 74,954 |
| Acked votes missing from `votes` | **0** | **322** |
| Failed requests (retried by the client) | 179 (0.24%) | 6 |
| Votes the client gave up on | 0 | 0 |
| Client p99 over the run | 442 ms | 100 ms |

322 is about what the killed replica had in memory: 1,000 votes/s ÷ 3 replicas × 1 s of pause. Two earlier runs
lost 335 and 286.
`before_write` looks better on every client-side number. The only place the loss shows is the invariant check.

## Invariants

`after_write` ([after_write/invariants.txt](after_write/invariants.txt)):

```
acked users: 74048, rows in votes: 74048, sum of counters: 74048
✅ nothing lost: 0 acked users missing from votes
✅ nothing double-counted: counters - votes = 0
✅ final result equals GROUP BY over votes
```

`before_write` ([before_write/invariants.txt](before_write/invariants.txt)), ❌ expected:

```
acked users: 74954, rows in votes: 74632, sum of counters: 74632
❌ nothing lost: 322 acked users missing from votes
✅ nothing double-counted: counters - votes = 0
✅ final result equals GROUP BY over votes
```

The final result still equals `GROUP BY` over `votes`: it is consistent, just with 322 votes fewer than users
were promised. Nothing downstream can tell.

## Why

An acknowledgement is a promise that the vote survives. With `after_write` the promise is made only once Kafka
has the vote, so a dead replica can lose only votes it has not acknowledged, and those users retry. With
`before_write` the promise is made by a process that can die before keeping it, and no retry, idempotency or
invariant downstream can bring back a vote that never reached the queue. The cost of doing it right is latency:
the user waits for the broker, which is why p99 rises during the pause.

The same holds one level down: the broker must not ack from memory either. Redpanda in dev mode does
(`write_caching`), and in [07](../07-failures/) a broker `kill -9` lost 43 acked votes until we turned it off.
