"""Scenario #8: Kafka key = contestant_id, a hot partition (owner: A).

Two runs of the same load: k6 -> nginx -> ingest -> Kafka (8 partitions) -> 4 workers, RATE votes/s for
DURATION s, Zipf s=2 (the leader gets about 60% of the votes).
  user_id        the key we use: votes spread evenly over the partitions
  contestant_id  every vote for one contestant goes to one partition, so one worker gets the leader's 60%

The workers write one vote per transaction (BATCH_SIZE=1) in both runs, so that one worker can take less than the
hot partition gets at a rate this laptop's ingest can produce. At full scale (30,000 votes/s) the same 60% would be
18,000 votes/s on one partition and one consumer, whatever the batch size.

python3 scenarios/08-hot-partition/run.py
python3 scenarios/08-hot-partition/run.py --render
"""
import json
import os
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../../tools"))
import scenario_lib as s  # noqa: E402

HERE = os.path.dirname(os.path.abspath(__file__))
RATE, DURATION = 1500, 120
CLIENT = {"RETRY": "backoff", "TIMEOUT_MS": 2000}
WORKER = {"BATCH_SIZE": 1}
RUNS = ["user_id", "contestant_id"]
PANELS = ["kafka_lag", "votes_rate", "lag_seconds", "cpu"]
GIF_PANELS = ["kafka_lag", "votes_rate", "lag_seconds"]


def partitions():
    """{partition: high watermark}"""
    out = s.compose("exec", "-T", "redpanda", "rpk", "topic", "describe", "votes", "-p", capture=True)
    return {int(line.split()[0]): int(line.split()[5]) for line in out.splitlines()[1:] if line.strip()}


def run(key):
    out = os.path.join(HERE, key)
    os.makedirs(out, exist_ok=True)
    s.up("ingest", KAFKA_KEY=key)
    s.up("worker", **WORKER)
    s.up("aggregator")
    s.reset()
    before = partitions()
    time.sleep(5)
    started = s.now_ms()
    s.annotate(f"08: KAFKA_KEY={key}, {RATE} votes/s")
    k6 = s.voters(RATE, duration_s=DURATION, log_path=os.path.join(out, "k6.txt"), **CLIENT)
    t0 = time.time() + 3
    k6.wait()
    end_of_load = time.time()
    s.annotate("load stopped")
    drain_started = time.time()
    s.wait_drain()
    drained_after = round(time.time() - drain_started)
    finished = s.now_ms()

    after = partitions()
    per_partition = {p: after[p] - before.get(p, 0) for p in after}
    total = sum(per_partition.values())
    window = int(end_of_load - t0)
    numbers = {
        "key": key, "messages": total,
        "share_per_partition": {p: round(n / total, 3) for p, n in sorted(per_partition.items())},
        "max_backlog_votes": round(s.prom(f"max(max_over_time(max by (partition) (kafka_consumer_lag)[{window}s:5s] "
                                          f"@ {end_of_load:.0f}))") or 0),
        "leaderboard_lag_max_s": round(s.prom(f"max(max_over_time(leaderboard_lag_seconds[{window}s] @ {end_of_load:.0f}))") or 0, 1),
        "counted_per_s": round(s.prom(f"sum(increase(votes_counted_total[{window}s] @ {end_of_load:.0f})) / {window}") or 0),
        "seconds_to_drain_after_load": drained_after,
    }
    s.up("aggregator", VOTING_OPEN="false")
    s.wait_final()
    numbers["checker_passed"] = s.check_invariants(out)
    with open(os.path.join(out, "results.json"), "w") as f:
        json.dump(numbers, f, indent=1)
    s.log(f"08 {key}: {numbers}")
    s.publish(out, started, finished + 5000, PANELS, GIF_PANELS)
    return numbers


def main():
    if "--render" in sys.argv:
        for key in RUNS:
            s.rerender_if_asked(os.path.join(HERE, key), PANELS, GIF_PANELS)
        return
    s.compose("up", "-d", "--wait", capture=True)
    results = [run(key) for key in RUNS]
    for service in ("ingest", "worker", "aggregator"):
        s.up(service)
    sys.exit(0 if all(r["checker_passed"] for r in results) else 1)


if __name__ == "__main__":
    main()
