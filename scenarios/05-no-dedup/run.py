"""Scenario #5: take the dedup layers away one by one (owner: A).

Three runs of the same load: k6 -> nginx -> ingest, RATE votes/s for DURATION s, and DUP_SHARE of the requests
are a second vote from a user who already voted (a double tap, a retry after a lost answer, a cheater).
  a  both layers on (default): Redis in ingest answers 409, the primary key in the worker is a backstop
  b  DEDUP=off in ingest: every repeat is accepted and reaches Kafka; the primary key still drops it
  c  DEDUP=off and IDEMPOTENT=false in the worker: repeats are counted
     (❌ expected: counters > votes, final result > unique users)

python3 scenarios/05-no-dedup/run.py
python3 scenarios/05-no-dedup/run.py --render
"""
import json
import os
import re
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../../tools"))
import scenario_lib as s  # noqa: E402

HERE = os.path.dirname(os.path.abspath(__file__))
RATE, DURATION, DUP_SHARE = 1000, 60, 0.2
CLIENT = {"RETRY": "backoff", "TIMEOUT_MS": 2000, "DUP_SHARE": DUP_SHARE}
RUNS = {
    "a": {"ingest": {}, "worker": {}},
    "b": {"ingest": {"DEDUP": "off"}, "worker": {}},
    "c": {"ingest": {"DEDUP": "off"}, "worker": {"IDEMPOTENT": "false"}},
}
PANELS = ["votes_rate", "ingest_outcomes"]   # not acked_vs_counted: its counters are per process and carry over between runs
GIF_PANELS = PANELS


def kafka_messages():
    out = s.compose("exec", "-T", "redpanda", "rpk", "topic", "describe", "votes", "-p", capture=True)
    return sum(int(line.split()[5]) for line in out.splitlines()[1:] if line.strip())


def run(key):
    out = os.path.join(HERE, key)
    os.makedirs(out, exist_ok=True)
    s.up("ingest", **RUNS[key]["ingest"])
    s.up("worker", **RUNS[key]["worker"])
    s.up("aggregator")
    s.reset()
    messages_before = kafka_messages()
    time.sleep(5)
    started = s.now_ms()
    flags = {**RUNS[key]["ingest"], **RUNS[key]["worker"]} or "defaults"
    s.annotate(f"05{key}: {flags}")
    k6 = s.voters(RATE, duration_s=DURATION, log_path=os.path.join(out, "k6.txt"), **CLIENT)
    k6.wait()
    finished = s.now_ms()
    s.wait_drain()

    votes, counted = (int(x) for x in s.psql("SELECT (SELECT count(*) FROM votes), "
                                             "(SELECT coalesce(sum(n), 0) FROM counters)")[0].split("|"))
    k6_text = open(os.path.join(out, "k6.txt")).read()
    requests = int(re.search(r"^\s*http_reqs\.*: (\d+)", k6_text, re.M).group(1))
    numbers = {"run": key, "flags": flags, "requests": requests, "kafka_messages": kafka_messages() - messages_before,
               "rows_in_votes": votes, "sum_of_counters": counted,
               "answered_409": round(s.prom(f'sum(increase(votes_received_total{{result="duplicate"}}'
                                            f'[{(finished - started) // 1000 + 10}s] @ {finished / 1000 + 5:.0f}))') or 0)}
    numbers["counted_twice"] = counted - votes
    s.up("aggregator", VOTING_OPEN="false")
    s.wait_final()
    numbers["checker_passed"] = s.check_invariants(out)
    with open(os.path.join(out, "results.json"), "w") as f:
        json.dump(numbers, f, indent=1)
    s.log(f"05{key}: {numbers}")
    s.publish(out, started, finished + 5000, PANELS, GIF_PANELS)
    return numbers


def main():
    if "--render" in sys.argv:
        for key in RUNS:
            s.rerender_if_asked(os.path.join(HERE, key), PANELS, GIF_PANELS)
        return
    s.compose("up", "-d", "--wait", capture=True)
    results = {key: run(key) for key in RUNS}
    for service in ("ingest", "worker", "aggregator"):
        s.up(service)
    # Expected: a and b pass, c counts repeats.
    ok = results["a"]["checker_passed"] and results["b"]["checker_passed"] and results["c"]["counted_twice"] > 0
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
