"""Scenario #6: ack a vote before Kafka has it, then lose an ingest replica (owner: A).

The same timeline twice, once with the real design (ACK_MODE=after_write) and once with the bad one
(ACK_MODE=before_write: reply 202 first, write to Kafka in the background):
  steady RATE votes/s through k6 -> nginx -> ingest, clients retrying with backoff;
  t=30    docker pause Redpanda (a broker hiccup: writes wait, nothing fails yet)
  t=31    kill -9 one ingest replica, with ~1 s of votes waiting for the broker
  t=31.5  unpause Redpanda
The pause is shorter than ingest's 2 s Kafka timeout, so the kill is the only thing that can lose a vote.

python3 scenarios/06-ack-before-write/run.py
python3 scenarios/06-ack-before-write/run.py --render
"""
import json
import os
import re
import subprocess
import sys
import time
import urllib.error
import urllib.request

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../../tools"))
import scenario_lib as s  # noqa: E402

HERE = os.path.dirname(os.path.abspath(__file__))
RATE, DURATION = 1000, 75
K6_START_S = 3
CLIENT = {"RETRY": "backoff", "MAX_ATTEMPTS": 10, "TIMEOUT_MS": 2000, "MAX_VUS": 3000}
RUNS = ["after_write", "before_write"]
PANELS = ["votes_rate", "ingest_outcomes", "ingest_latency", "ingest_inflight"]
GIF_PANELS = ["votes_rate", "ingest_outcomes", "ingest_latency"]


def at(t0, second):
    time.sleep(max(0.0, t0 + second - time.time()))


def wait_final(timeout=30):
    """nginx may still send the first requests to the old aggregator container: wait until /results/final answers."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            urllib.request.urlopen("http://localhost:8080/results/final", timeout=2)
            return
        except urllib.error.HTTPError as e:
            if e.code not in (502, 503, 504):
                return
        except OSError:
            pass
        time.sleep(1)


def run(mode):
    out = os.path.join(HERE, mode)
    os.makedirs(out, exist_ok=True)
    s.up("ingest", ACK_MODE=mode)
    s.up("worker")
    s.up("aggregator")
    s.reset()
    time.sleep(10)
    started = s.now_ms()
    s.annotate(f"06: ACK_MODE={mode}, {RATE} votes/s")
    k6 = s.voters(RATE, duration_s=DURATION, log_path=os.path.join(out, "k6.txt"), **CLIENT)
    t0 = time.time() + K6_START_S

    at(t0, 30)
    s.annotate("pause Redpanda")
    s.compose("pause", "redpanda", capture=True)
    at(t0, 31)
    victim = s.compose("ps", "-q", "ingest", capture=True).split()[0]
    subprocess.run(["docker", "kill", "-s", "KILL", victim], capture_output=True, check=True)
    s.annotate("kill -9 one ingest replica")
    at(t0, 31.5)
    s.compose("unpause", "redpanda", capture=True)
    s.annotate("unpause Redpanda")

    k6.wait()
    finished = s.now_ms()
    s.wait_drain()
    s.up("aggregator", VOTING_OPEN="false")
    wait_final()
    ok = s.check_invariants(out)
    text = open(os.path.join(out, "invariants.txt")).read()
    acked = re.search(r"acked users: (\d+)", text)
    missing = re.search(r"(\d+) acked users missing", text)
    k6_text = open(os.path.join(out, "k6.txt")).read()
    given_up = re.search(r"^\s*votes_failed\.*: (\d+)", k6_text, re.M)
    numbers = {"mode": mode, "acked": int(acked.group(1)) if acked else None,
               "acked_but_lost": int(missing.group(1)) if missing else None,
               "votes_given_up": int(given_up.group(1)) if given_up else 0, "checker_passed": ok}
    with open(os.path.join(out, "results.json"), "w") as f:
        json.dump(numbers, f, indent=1)
    s.log(f"06 {mode}: {numbers}")
    s.up("ingest")
    s.up("aggregator")
    s.publish(out, started, finished + 5000, PANELS, GIF_PANELS)
    return numbers


def main():
    if "--render" in sys.argv:
        for mode in RUNS:
            s.rerender_if_asked(os.path.join(HERE, mode), PANELS, GIF_PANELS)
        return
    s.compose("up", "-d", "--wait", capture=True)
    results = [run(mode) for mode in RUNS]
    # Expected: nothing lost with after_write, some acked votes lost with before_write.
    expected = results[0]["acked_but_lost"] == 0 and (results[1]["acked_but_lost"] or 0) > 0
    sys.exit(0 if expected else 1)


if __name__ == "__main__":
    main()
