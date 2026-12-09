"""Failures on the ingest side (owner: A): one timeline, three failures, then the invariants.

Votes go the real way (k6 -> nginx -> ingest -> Kafka -> workers -> Postgres): a steady RATE votes/s for
DURATION s, DUP_SHARE of them re-sent by users who already voted, clients retrying with backoff and jitter.
  t=30   kill -9 Redis, start it again 30 s later        (dedup filter and stats gone)
  t=90   kill -9 Redpanda, start it again 30 s later     (the queue gone: ingest must not ack)
  t=180  kill -9 one of the three ingest replicas        (60 s after Kafka is back, so the retries are over)

python3 scenarios/07-failures/run_a.py
python3 scenarios/07-failures/run_a.py --render   # re-render the last run
"""
import json
import os
import re
import subprocess
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../../tools"))
import scenario_lib as s  # noqa: E402

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "a")
RATE, DURATION, DUP_SHARE = 1000, 240, 0.05   # ~50% of the ingest ceiling on this laptop (~2,000 votes/s)
K6_START_S = 3
# Backoff 0.1, 0.2, 0.4 ... capped at 10 s, with full jitter: 10 attempts span the 30 s outages for most users.
CLIENT = {"RETRY": "backoff", "MAX_ATTEMPTS": 10, "TIMEOUT_MS": 2000, "MAX_VUS": 3000, "DUP_SHARE": DUP_SHARE}
PANELS = ["votes_rate", "ingest_outcomes", "ingest_latency", "kafka_lag", "ingest_inflight", "cpu"]
GIF_PANELS = ["votes_rate", "ingest_outcomes", "kafka_lag"]
PHASES = {"redis": (30, 60), "kafka": (90, 120), "ingest": (180, DURATION)}


def at(t0, second):
    time.sleep(max(0.0, t0 + second - time.time()))


def rate_between(metric, t0, start_s, end_s):
    window = int(end_s - start_s)
    return round(s.prom(f"sum(increase({metric}[{window}s] @ {t0 + end_s:.0f})) / {window}") or 0.0)


def total_between(metric, t0, start_s, end_s):
    window = int(end_s - start_s)
    return round(s.prom(f"sum(increase({metric}[{window}s] @ {t0 + end_s:.0f}))") or 0.0)


def kafka_messages():
    out = s.compose("exec", "-T", "redpanda", "rpk", "topic", "describe", "votes", "-p", capture=True)
    return sum(int(line.split()[5]) for line in out.splitlines()[1:] if line.strip())


def recovered_after(t0, end_s, threshold=0.9):
    """Seconds after end_s until confirmed votes stay >= threshold x RATE for 10 s (2 s steps)."""
    for dt in range(0, 90, 2):
        values = [s.prom(f"sum(rate(k6_votes_ok_total[10s] @ {t0 + end_s + dt + k:.0f}))") or 0 for k in (0, 4, 8)]
        if all(v >= threshold * RATE for v in values):
            return dt
    return None


def main():
    if s.rerender_if_asked(OUT, PANELS, GIF_PANELS):
        return
    os.makedirs(OUT, exist_ok=True)
    s.compose("up", "-d", "--wait", capture=True)
    for service in ("ingest", "worker", "aggregator"):
        s.up(service)
    s.reset()
    # Drop old messages: after an unclean broker restart the workers may lose their offsets and start from the
    # beginning of the topic (auto_offset_reset=earliest), which would re-insert votes of earlier runs.
    s.compose("exec", "-T", "redpanda", "rpk", "topic", "trim-prefix", "votes", "-o", f"@{s.now_ms()}",
              "--no-confirm", capture=True)
    messages_before = kafka_messages()
    time.sleep(10)
    started = s.now_ms()
    s.annotate(f"07a: {RATE} votes/s, retries with backoff")
    k6 = s.voters(RATE, duration_s=DURATION, log_path=os.path.join(OUT, "k6.txt"), **CLIENT)
    t0 = time.time() + K6_START_S

    at(t0, 30)
    s.annotate("kill -9 Redis")
    s.compose("kill", "-s", "SIGKILL", "redis", capture=True)
    at(t0, 60)
    s.compose("start", "redis", capture=True)
    s.annotate("Redis started")

    at(t0, 90)
    s.annotate("kill -9 Redpanda")
    s.compose("kill", "-s", "SIGKILL", "redpanda", capture=True)
    at(t0, 120)
    s.compose("start", "redpanda", capture=True)
    s.annotate("Redpanda started")

    at(t0, 180)
    victim = s.compose("ps", "-q", "ingest", capture=True).split()[0]
    s.annotate("kill -9 one ingest replica")
    subprocess.run(["docker", "kill", "-s", "KILL", victim], capture_output=True, check=True)

    k6.wait()
    finished = s.now_ms()
    s.wait_drain()

    stored = int(s.psql("SELECT count(*) FROM votes")[0])
    older = int(s.psql(f"SELECT count(*) FROM votes WHERE voted_at < to_timestamp({started / 1000 - 15})")[0])
    k6_text = open(os.path.join(OUT, "k6.txt")).read()

    def k6_value(key):
        m = re.search(rf"^\s*{key}\.*: (\d+)", k6_text, re.M)
        return int(m.group(1)) if m else 0

    numbers = {
        "confirmed_per_s_normal": rate_between("k6_votes_ok_total", t0, 10, 30),
        "redis": {
            "confirmed_per_s": rate_between("k6_votes_ok_total", t0, *PHASES["redis"]),
            "redis_errors_in_ingest": total_between("ingest_redis_errors_total", t0, 28, 62),
            "duplicates_caught_by_ingest_per_s": rate_between('votes_received_total{result="duplicate"}', t0,
                                                              *PHASES["redis"]),
            "duplicates_caught_by_ingest_per_s_normal": rate_between('votes_received_total{result="duplicate"}',
                                                                     t0, 10, 30),
        },
        "kafka": {
            "confirmed_per_s": rate_between("k6_votes_ok_total", t0, *PHASES["kafka"]),
            "ingest_503_total": total_between('votes_received_total{result="error"}', t0, 88, 135),
            "accepted_while_down": total_between('votes_received_total{result="accepted"}', t0, 92, 120),
            "seconds_to_recover_after_start": recovered_after(t0, PHASES["kafka"][1]),
        },
        "ingest_replica": {
            "confirmed_per_s_after_kill": rate_between("k6_votes_ok_total", t0, 190, DURATION),
            "failed_requests_10s_after_kill": total_between('k6_http_reqs_total{scenario="voters",expected_response="false"}',
                                                            t0, 180, 190),
        },
        "votes_offered": k6_value("votes_offered"), "votes_confirmed": k6_value("votes_ok"),
        "votes_given_up": k6_value("votes_failed"), "dropped_iterations": k6_value("dropped_iterations"),
        "kafka_messages": kafka_messages() - messages_before, "stored_votes": stored,
        "stored_votes_from_before_this_run": older,
    }
    numbers["messages_not_stored"] = numbers["kafka_messages"] - stored
    with open(os.path.join(OUT, "results.json"), "w") as f:
        json.dump({"rate": RATE, "duration_s": DURATION, "client": CLIENT, **numbers}, f, indent=1)
    s.log(f"07a: {json.dumps(numbers)}")

    s.up("aggregator", VOTING_OPEN="false")   # close the window so the checker compares the final result too
    ok = s.check_invariants(OUT)
    s.up("ingest")      # bring the killed replica back
    s.up("aggregator")
    s.publish(OUT, started, finished + 5000, PANELS, GIF_PANELS)
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
