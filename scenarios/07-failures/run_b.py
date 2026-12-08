"""Failures on the counting and reading side (owner: B): one timeline, three failures, then the invariants.

Steady 3,000 votes/s and 100 leaderboard reads/s for 220 s:
  t=30   kill -9 one counter-worker (it stays dead; the other three take over its partitions)
  t=75   kill the aggregator, start it again 15 s later
  t=130  kill -9 Postgres, start it again 30 s later

python3 scenarios/07-failures/run_b.py
"""
import os
import subprocess
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../../tools"))
import scenario_lib as s  # noqa: E402

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "b")
RATE, READ_RATE, DURATION = 3000, 100, 220
PANELS = ["votes_rate", "kafka_lag", "leaderboard_reads", "lag_seconds", "cpu", "pg_connections"]
GIF_PANELS = ["votes_rate", "kafka_lag", "leaderboard_reads"]


def at(t0, second):
    time.sleep(max(0.0, t0 + second - time.time()))


def main():
    if s.rerender_if_asked(OUT, PANELS, GIF_PANELS):
        return
    os.makedirs(OUT, exist_ok=True)
    s.compose("up", "-d", "--wait", capture=True)
    s.up("worker")
    s.up("aggregator")
    s.reset()
    started, t0 = s.now_ms(), time.time()
    writer = s.produce(RATE * DURATION, RATE, background=True)
    reader = s.readers(READ_RATE, DURATION)

    at(t0, 30)
    victim = s.compose("ps", "-q", "worker", capture=True).split()[0]
    s.annotate("kill -9 one worker")
    subprocess.run(["docker", "kill", "-s", "KILL", victim], capture_output=True, check=True)

    at(t0, 75)
    s.annotate("kill aggregator")
    s.compose("kill", "aggregator", capture=True)
    at(t0, 90)
    s.compose("start", "aggregator", capture=True)
    s.annotate("aggregator started")

    at(t0, 130)
    s.annotate("kill -9 Postgres")
    s.compose("kill", "-s", "SIGKILL", "postgres", capture=True)
    at(t0, 160)
    s.compose("start", "postgres", capture=True)
    s.annotate("Postgres started")

    reader.wait()
    writer.wait()
    s.wait_drain()
    finished = s.now_ms()
    s.up("aggregator", VOTING_OPEN="false")   # close the window so the checker can compare the final result too
    ok = s.check_invariants(OUT)
    s.up("worker")   # bring the killed worker back
    s.up("aggregator")
    s.publish(OUT, started, finished + 5000, PANELS, GIF_PANELS)
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
