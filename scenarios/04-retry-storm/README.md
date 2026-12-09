# 04. Synchronous database write + client retries without backoff (retry storm)

Decision we made instead: ingest acks a vote once Kafka has it and the workers write to Postgres in batches
behind the queue; under overload ingest can shed load with `429 + Retry-After`, and clients retry with
exponential backoff and jitter. Lecture: L4 (the queue as a buffer between services); also L1 (load, overload).

## What breaks

Without the queue, each vote is a Postgres transaction inside the HTTP request. A short spike above what the
database path holds makes requests wait for a connection longer than the client's timeout. The client gives up
and immediately sends the same vote again, but the server still runs the abandoned request. Now every request
the database finishes is one nobody waits for, the queue in front of the database never gets shorter, and the
retries keep the load at several times the real demand. The spike is over, users send votes at the normal rate
again, and the system still confirms almost nothing: a metastable failure.

```mermaid
flowchart LR
    U[users, 400 votes/s<br/>spike: 1,200] -->|timeout 500 ms,<br/>retry at once| N[nginx]
    N --> I["ingest ×3<br/>(sync_db)"]
    I -->|"wait for 1 of 4 connections<br/>per replica"| PG[(Postgres<br/>12 ms per commit)]
    I -.->|reply after the client left| X[nobody]
    style PG fill:#fdd,stroke:red
    linkStyle 0,2 stroke:red,stroke-width:3px;
```

## How it was measured

`python3 scenarios/04-retry-storm/run.py` (about 20 minutes, three runs; `run.py a` for one of them).
Votes go the real way: k6 (`load/vote.js`, `PROFILE=spike`) → nginx → three ingest replicas. The load is
400 votes/s for 1 min, 1,200 votes/s for 30 s, then 400 votes/s for 3 min. A vote is sent by one of 800
simulated users, who wait 500 ms for an answer and try up to 6 times.

| Run | Ingest | Client |
|---|---|---|
| a | `WRITE_MODE=sync_db`: one transaction per vote inside the request | retries at once (`RETRY=immediate`) |
| b | `sync_db` + `MAX_INFLIGHT=8` per replica: extra requests get `429 + Retry-After: 1` | exponential backoff with full jitter, honours `Retry-After` |
| c | `WRITE_MODE=queue` (the real design): ack after the Kafka write | retries at once, same client as (a) |

**The database is made slow on purpose.** On the laptop a Postgres commit takes well under a millisecond, so
the sync path would be limited by ingest's CPU and not by the database. In production the database is across
the network, often with a synchronous replica, and a commit takes milliseconds. So in (a) and (b) each sync
transaction holds its connection 12 ms longer (`DB_DELAY_MS=12`, `pg_sleep` inside the transaction) and each
ingest replica has 4 connections (`PG_POOL_SIZE=4`). That gives the sync path about 600 to 700 votes/s, and
400 votes/s is about 60% of it. In (c) the setting has no effect: ingest doesn't touch Postgres, and the
workers write 500 votes per transaction, so a 12 ms commit would cost them almost nothing.

This base rate differs from the [ceiling](../ceiling/)'s 60% on purpose: here the narrow point has to be the
database write, not ingest's CPU.

## Recording

Run (a), naive:

![](a/recording.gif)

Panels: votes per second (offered by users, actual requests with retries, accepted by ingest, confirmed to
users in time), ingest outcomes, ingest latency. The red lines mark the start, the spike and the end of the
spike. Runs (b) and (c): [b/recording.gif](b/recording.gif), [c/recording.gif](c/recording.gif). Every run
also has CPU, requests in flight and Postgres connections in its folder.

## Numbers

| | (a) naive | (b) shedding + backoff | (c) queue |
|---|---|---|---|
| Confirmed votes/s before the spike | 424 | 424 | 436 |
| Confirmed votes/s during the spike (1,200 offered) | **34** | 883 | **1,192** |
| Highest request rate, retries included | 1,712 | 1,681 | 1,205 |
| Back to the normal rate after the spike ended | **102 s later** | 2 s | 2 s |
| Votes users gave up on (6 attempts) | 29,903 | 559 | 0 |
| Votes k6 could not start (all 800 users busy) | 38,363 | 8,355 | 0 |
| p99 at the client | 504 ms (= the timeout) | 28 ms | 12 ms |

"Before the spike" covers seconds 30 to 60, so the first numbers are slightly above 400 because of how the
window lines up. Raw numbers per run: `a/results.json`, `b/results.json`, `c/results.json`, k6 summaries in
`*/k6.txt`.

## Invariants

All three runs: ✅ nothing lost, ✅ nothing double-counted, ✅ final result equals `GROUP BY` over `votes`
([a](a/invariants.txt), [b](b/invariants.txt), [c](c/invariants.txt)). The retry storm loses no data: every
vote a client saw confirmed is stored once, and the votes users gave up on were either never stored or are
stored once (the primary key drops the repeats). The cost is availability: in (a) about 30,000 users gave up.

## Why

In (a) the spike pushed the request queue in front of the database past the client's 500 ms timeout. From then
on every vote the database stored was one whose client had already left, so a client almost never saw a
confirmation and retried at once. After the spike users went back to 400 votes/s, but the retries kept about
1,600 requests/s coming, four times the demand and more than twice what the sync path holds. The trigger was
gone and the overload stayed: for 102 s the system confirmed close to nothing while ingest and Postgres were
busy. It came back on its own, most likely once enough users ran out of attempts and stopped retrying; we
did not measure that directly. On the CPU panel nginx sits at its
one-core limit for long stretches of the storm, because every timeout closes a connection and the retry opens a
new one, so part of the wasted work happens at the front door.

(b) keeps the same slow database and fixes the two feedback loops. Ingest holds at most 8 requests per replica,
twice its connections, and answers the rest at once with `429` instead of letting them queue, so the requests
it does take finish well within the timeout: during the spike 883 votes/s were confirmed, about what the sync
path holds, and p99 stayed at 28 ms. Clients wait before retrying (at least the `Retry-After` second, then
longer with random jitter), so retries spread out instead of arriving together. When the spike ended the system
was back to normal within 2 s.

(c) removes the cause. Ingest only appends the vote to Kafka, which takes a few milliseconds and doesn't depend
on Postgres, so the spike stayed below what ingest holds (about 2,000 votes/s on this laptop and 6,000 on
the demo laptop, see the [ceiling](../ceiling/)): every vote was confirmed, nothing timed out, nothing was retried, and the workers
stored the votes as fast as they came. The queue absorbs the difference between how fast votes arrive and how
fast the database can take them; the same retrying client that broke (a) did no harm here.

## Load generator notes

Two problems in k6 itself made earlier runs of (a) look worse than the system was, and are fixed:

1. k6 writes a warning line for every failed request. In a retry storm that logging alone took k6 to its
   3-core limit. `scenario_lib.voters` now runs k6 with `--log-output=none`.
2. Every client timeout closes a TCP connection, which stays in `TIME_WAIT` for 60 s. At about 1,000 timeouts
   per second the k6 container ran out of its ~28,000 local ports after about 25 s, and k6 spent its CPU
   retrying `connect()` while sending almost nothing. The chart showed a system doing nothing, which was k6
   stuck, not the system. The k6 service now has `net.ipv4.ip_local_port_range=1024 65535` and
   `tcp_tw_reuse=1`; with them k6 stays below 0.7 cores for the whole storm.

Run (c) is from before the second fix; it had no timeouts, so the fix doesn't apply to it. Runs (a) and (b)
were repeated with both fixes.
