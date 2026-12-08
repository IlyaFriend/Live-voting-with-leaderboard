"""Scenario #3: one counter per contestant vs N sharded counters (owner: B).

Each run: 100k votes wait in Kafka, then 8 workers start and drain them. Throughput = votes / drain time.
BATCH_SIZE=1 (a transaction per vote) makes every vote take the row lock of its contestant's shard.
The last run shows the other fix: batching (pre-aggregation) with a single counter.

python3 scenarios/03-hot-counter/run.py
"""
import os
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../../tools"))
import scenario_lib as s  # noqa: E402

HERE = os.path.dirname(os.path.abspath(__file__))
WORKERS = 8
# (COUNTER_SHARDS, BATCH_SIZE, votes): the batching run gets a bigger backlog so its drain lasts long enough to time.
RUNS = [(1, 1, 100_000), (4, 1, 100_000), (16, 1, 100_000), (64, 1, 100_000), (1, 500, 1_500_000)]
# votes_stored comes from Postgres: the worker counters miss the first seconds of each run, because Prometheus
# discovers the freshly started workers a few seconds late.
PANELS = ["votes_stored", "worker_batch", "cpu", "pg_waits"]
GIF_PANELS = ["votes_stored", "worker_batch", "cpu"]


def drain_run(shards, batch, votes):
    s.reset()
    s.compose("stop", "worker", capture=True)
    s.produce(votes, rate=50_000)
    marked = s.now_ms()
    s.annotate(f"#3: {shards} shard(s), batch {batch}")
    s.up("worker", WORKER_REPLICAS=WORKERS, COUNTER_SHARDS=shards, BATCH_SIZE=batch)
    # Time from the first poll that sees progress; votes counted before it are left out of the numerator too.
    first, counted_at_first = None, 0
    while (counted := s.counted_total()) < votes:
        if counted and first is None:
            first, counted_at_first = time.time(), counted
        time.sleep(0.25)
    seconds = time.time() - first
    window = f"{max(int(seconds) + 4, 10)}s"
    mean = s.prom(f"sum(increase(worker_batch_seconds_sum[{window}])) / sum(increase(worker_batch_seconds_count[{window}]))")
    locks = s.prom(f'max_over_time(sum(pg_waiting_sessions{{wait_event_type="Lock"}})[{window}:2s])') or 0
    row = {"shards": shards, "batch": batch, "votes": votes, "votes_per_s": round((votes - counted_at_first) / seconds),
           "mean_ms": round(mean * 1000, 2) if mean == mean and mean else "n/a", "max_lock_waits": int(locks), "marked_ms": marked}
    s.log(f"result: {row}")
    time.sleep(8)   # a visible gap between runs on the graphs
    return row


def main():
    if s.rerender_if_asked(HERE, PANELS, GIF_PANELS):
        return
    s.compose("up", "-d", "--wait", capture=True)
    only = sys.argv[sys.argv.index("--only") + 1] if "--only" in sys.argv else None   # e.g. --only 1,500
    runs = [r for r in RUNS if only is None or f"{r[0]},{r[1]}" == only]
    rows = [drain_run(*r) for r in runs]
    finished = s.now_ms()
    s.up("worker")   # back to defaults

    lines = [f"| {r['shards']} | {r['batch']} | {r['votes']:,} | {r['votes_per_s']:,} | {r['mean_ms']} | {r['max_lock_waits']} |"
             for r in rows]
    print("\n".join(lines))
    if only:   # a partial rerun: print the rows, keep the recorded run and its images
        return
    header = ["| Shards | Batch | Votes | Votes/s | Mean transaction, ms | Max sessions waiting on a lock |",
              "|---|---|---|---|---|---|"]
    with open(os.path.join(HERE, "results.md"), "w") as f:
        f.write(f"{WORKERS} workers, each run drained from a pre-filled queue.\n\n" + "\n".join(header + lines) + "\n")

    # Start the graphs at the first run, not before: the previous scenario can still be busy in Postgres.
    s.publish(HERE, rows[0]["marked_ms"] - 3000, finished, PANELS, GIF_PANELS)


if __name__ == "__main__":
    main()
