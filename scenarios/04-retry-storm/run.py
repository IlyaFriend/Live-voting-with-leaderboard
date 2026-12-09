"""Scenario #4: synchronous database write + client retries without backoff (owner: A). Lecture: L4.

Votes go through the real HTTP path (k6 -> nginx -> ingest). Load (k6 PROFILE=spike): 1 min at BASE votes/s,
30 s at 3 x BASE, 3 min at BASE again. The client gives up on a request after TIMEOUT_MS and tries again,
up to MAX_ATTEMPTS times per vote. Three runs, each in its own folder:

  a/  WRITE_MODE=sync_db, RETRY=immediate                             naive
  b/  WRITE_MODE=sync_db, MAX_INFLIGHT=8 per replica, RETRY=backoff    load shedding + backoff with jitter
  c/  WRITE_MODE=queue,   RETRY=immediate                             our queue, same client as (a)

The sync path gets a simulated slow commit (DB below); in (c) it has no effect, because ingest doesn't touch
the database.

python3 scenarios/04-retry-storm/run.py            # all three runs (~20 min)
python3 scenarios/04-retry-storm/run.py a c        # only some of them
python3 scenarios/04-retry-storm/run.py --render   # re-render the last runs
"""
import json
import os
import re
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../../tools"))
import scenario_lib as s  # noqa: E402

HERE = os.path.dirname(os.path.abspath(__file__))
# The database is the slow part: each sync write holds one of 4 connections per ingest replica for 12 ms more,
# standing in for a database across the network with a synchronous replica (on a laptop a commit is < 1 ms).
# That gives the sync path ~600-700 votes/s; ingest with the queue holds ~2,000 votes/s.
DB = {"PG_POOL_SIZE": 4, "DB_DELAY_MS": 12}
BASE = 400           # ~60% of what the sync path holds
TIMEOUT_MS = 500
MAX_ATTEMPTS = 6
# Finite client population: 800 VUs x a 500 ms timeout = up to ~1,600 requests/s once everything times out,
# well above what the sync path holds. Check the CPU panel: k6 must stay below its limit, or a starved k6 sends
# fewer retries and the system recovers for the wrong reason.
MAX_VUS = 800
K6_START_S = 3       # k6 needs a few seconds before the first request
SPIKE_AT, SPIKE_END, END = 60, 91, 272   # seconds from the first request (see load/vote.js, PROFILE=spike)

RUNS = {
    "a": ({"WRITE_MODE": "sync_db", **DB}, {"RETRY": "immediate"}, "naive: sync DB write, immediate retries"),
    "b": ({"WRITE_MODE": "sync_db", **DB, "MAX_INFLIGHT": 8}, {"RETRY": "backoff"},
          "load shedding (MAX_INFLIGHT=8) + backoff with jitter"),
    "c": ({**DB}, {"RETRY": "immediate"}, "queue: ack after the Kafka write, immediate retries"),
}
PANELS = ["votes_rate", "ingest_outcomes", "ingest_latency", "ingest_inflight", "cpu", "pg_connections"]
GIF_PANELS = ["votes_rate", "ingest_outcomes", "ingest_latency"]


def at(t0, second):
    time.sleep(max(0.0, t0 + second - time.time()))


def rate_between(metric, t0, start_s, end_s):
    """Average per-second rate of a counter between two moments of the run."""
    window = int(end_s - start_s)
    return s.prom(f"sum(increase({metric}[{window}s] @ {t0 + end_s:.0f})) / {window}") or 0.0


def wait_ingest_idle(timeout=120):
    """In (a) ingest keeps working on requests the clients already gave up on; let it finish before checking."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        if (s.prom("sum(ingest_inflight)") or 0) == 0:
            return
        time.sleep(2)


def k6_summary(path):
    text = open(path).read()

    def value(key):
        m = re.search(rf"^\s*{key}\.*: (\S+)", text, re.M)
        return m.group(1) if m else "0"

    p99 = re.search(r"http_req_duration\.*:.*p\(99\)=(\S+)", text)
    return {"votes_offered": int(value("votes_offered")), "votes_ok": int(value("votes_ok")),
            "votes_failed": int(value("votes_failed")), "dropped_iterations": int(value("dropped_iterations")),
            "http_reqs": int(value("http_reqs")), "client_p99": p99.group(1) if p99 else "-"}


def run(key):
    out = os.path.join(HERE, key)
    os.makedirs(out, exist_ok=True)
    flags, client, label = RUNS[key]
    s.up("ingest", **flags)
    s.up("worker")
    s.up("aggregator")
    s.reset()
    time.sleep(10)                       # a flat start on the charts
    started = s.now_ms()
    s.annotate(f"04{key}: {label}, {BASE} votes/s")
    k6 = s.voters(BASE, profile="spike", log_path=os.path.join(out, "k6.txt"), TIMEOUT_MS=TIMEOUT_MS,
                  MAX_ATTEMPTS=MAX_ATTEMPTS, MAX_VUS=MAX_VUS, PRE_VUS=MAX_VUS, **client)
    t0 = time.time() + K6_START_S
    at(t0, SPIKE_AT)
    s.annotate(f"spike: {BASE * 3} votes/s for 30 s")
    at(t0, SPIKE_END)
    s.annotate(f"back to {BASE} votes/s")
    k6.wait()
    finished = s.now_ms()

    numbers = {
        "goodput_before_spike": rate_between("k6_votes_ok_total", t0, 30, SPIKE_AT),
        "goodput_during_spike": rate_between("k6_votes_ok_total", t0, SPIKE_AT, SPIKE_END),
        "goodput_last_60s": rate_between("k6_votes_ok_total", t0, END - 60, END),
        "requests_last_60s": rate_between('k6_http_reqs_total{scenario="voters"}', t0, END - 60, END),
        "accepted_by_ingest_last_60s": rate_between('votes_received_total{result="accepted"}', t0, END - 60, END),
        **k6_summary(os.path.join(out, "k6.txt")),
    }
    numbers = {k: round(v) if isinstance(v, float) else v for k, v in numbers.items()}
    with open(os.path.join(out, "results.json"), "w") as f:
        json.dump({"run": key, "label": label, "flags": flags, "client": client, "base": BASE, **numbers}, f, indent=1)
    s.log(f"04{key}: {numbers}")

    wait_ingest_idle()
    s.wait_drain()
    s.up("aggregator", VOTING_OPEN="false")   # close the window so the checker compares the final result too
    ok = s.check_invariants(out)
    s.up("ingest")
    s.up("aggregator")
    s.publish(out, started, finished + 5000, PANELS, GIF_PANELS)
    return ok


def main():
    keys = [a for a in sys.argv[1:] if a in RUNS] or list(RUNS)
    if "--render" in sys.argv:
        for key in keys:
            s.rerender_if_asked(os.path.join(HERE, key), PANELS, GIF_PANELS)
        return
    s.compose("up", "-d", "--wait", capture=True)
    results = [run(key) for key in keys]
    sys.exit(0 if all(results) else 1)


if __name__ == "__main__":
    main()
