# Lag grid: how far the leaderboard lags behind the votes

Question 2 from the problem statement: how far does the leaderboard lag behind the accepted votes at
different load levels and aggregation intervals? Lecture: L5 (eventual consistency).

## What is measured

Lag is the age of the data a viewer sees: at the moment a `GET /leaderboard` response is served, now minus
`counted_through`, the time up to which every vote is in the snapshot. It includes the time the snapshot has
been sitting in memory as well as the time it took to build. During the whole run 50 viewers per second poll
the leaderboard, and the aggregator records the `lag_seconds` of every response in the histogram
`leaderboard_served_lag_seconds`; p99 and mean come from that histogram. For each cell the aggregator is
restarted with that `AGG_INTERVAL_MS`, warmed up for 8 s, then measured over 30 s.

```mermaid
flowchart LR
    V[vote accepted] -->|Kafka| W[worker commits it]
    W -->|"reports progress every 0.5 s"| R[(Redis)]
    R --> A["aggregator: SUM(counters)<br/>every AGG_INTERVAL_MS"]
    A --> S[snapshot in memory] --> U[viewer]
```

`python3 scenarios/lag-grid/run.py` (about 12 minutes).

## Result

![](heatmap.png)

![](recording.gif)

Panels: lag served to viewers (mean and p99 over 10 s), votes counted per second (1,000, then 4,000, then
8,000), CPU per container. Each red line is one cell: the aggregator restarted with the next interval.

Full table with mean lag, aggregation time and CPU: [results.md](results.md).

## Why

The mean lag is about half the aggregation interval plus up to 0.5 s, and p99 is about one interval plus
0.5 to 0.9 s. A snapshot is on average half an interval old and at worst a whole interval; the workers add
their own delay on top (a Kafka fetch, the batch transaction, and progress reports every 0.5 s). At
1,000 votes/s that extra part is smaller (under 0.25 s on the mean), most likely because with so few votes
per partition the partitions are often fully caught up when a worker reports, and a caught-up partition
counts as current. Beyond that the load changes the result much less than the interval does: the workers keep
up and the Kafka backlog stays at 0 for the whole run.

Freshness is almost free here. One aggregation sums at most 26 × 16 counter rows and takes 1 to 3 ms;
even at 100 ms intervals the aggregator, which also serves the 50 viewer requests per second, uses at most
0.05 of a core. Postgres CPU is 0.05, 0.11 and 0.17 of a core at 1,000, 4,000 and 8,000 votes/s whatever the
interval, so it is set by the inserts, not by the aggregation. The trade-off between freshness and throughput
from the problem statement shows up when the leaderboard aggregates over the votes themselves (scenario #1);
pre-aggregated counters make it negligible.

The 2 s target holds for intervals up to 1 s at every load we tried (worst p99 1.86 s, at 4,000 votes/s). At
2 s intervals p99 reaches 2.85 s, so we keep the default at 1 s. The p99 values are interpolated inside
histogram buckets (1.5, 2, 2.5 s and so on), and 1.99 s at 1,000 votes/s and 2 s intervals sits on a bucket
edge. Each cell is a single 30 s window: between two runs the same cell moved by up to half a second (at
1,000 votes/s), while the conclusion about the 2 s target stayed the same.
