"""Invariant checker (owner: B). Run after every scenario: python3 tools/check_invariants.py

0. wait until the broker reports consumer-group lag 0 twice in a row (rpk group describe counters)
1. every acked user (data/acks/*.log, lines `user_id,contestant_id`) is in votes      -> nothing lost
2. per contestant, SUM(counters.n) == count(*) FROM votes                            -> nothing double-counted
3. GET /results/final == GROUP BY over votes (only once the window is closed)        -> final result is exact

No dependencies: Postgres and Redpanda via `docker compose exec`, the API via urllib.
"""
import glob
import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
API = os.environ.get("API_URL", "http://localhost:8080")
DRAIN_TIMEOUT_S = 300
PSQL = ["docker", "compose", "exec", "-T", "postgres", "psql", "-U", "vote", "-At", "-v", "ON_ERROR_STOP=1"]


def get_json(url):
    with urllib.request.urlopen(url, timeout=10) as r:
        return json.load(r)


def broker_lag():
    out = subprocess.run(["docker", "compose", "exec", "-T", "redpanda", "rpk", "group", "describe", "counters"],
                         capture_output=True, text=True, cwd=ROOT)
    for line in out.stdout.splitlines():
        if line.startswith("TOTAL-LAG"):
            return int(line.split()[1])
    sys.exit(f"can't read consumer lag: {out.stdout or out.stderr}")


def wait_for_drain():
    deadline, zeros = time.time() + DRAIN_TIMEOUT_S, 0
    while time.time() < deadline:
        lag = broker_lag()
        zeros = zeros + 1 if lag == 0 else 0
        if zeros == 2:
            return
        if lag:
            print(f"waiting for the queue to drain: {lag} votes pending", flush=True)
        time.sleep(2)
    sys.exit(f"queue did not drain in {DRAIN_TIMEOUT_S}s")


def psql(script):
    out = subprocess.run(PSQL, input=script, capture_output=True, text=True, cwd=ROOT)
    if out.returncode != 0:
        sys.exit(f"psql failed: {out.stderr.strip()}")
    return [line for line in out.stdout.splitlines() if line]


def unseen_acked_users():
    """Load the ack logs into a temp table and return (acked users, acked users missing from votes)."""
    lines = [line.rstrip("\n") + "\n" for path in glob.glob(os.path.join(ROOT, "data/acks/*.log"))
             for line in open(path) if line.strip()]
    script = ("CREATE TEMP TABLE acked (user_id text, contestant_id int);\n"
              "COPY acked FROM STDIN WITH (FORMAT csv);\n" + "".join(lines) + "\\.\n"
              "SELECT count(DISTINCT user_id) FROM acked;\n"
              "SELECT count(*) FROM (SELECT DISTINCT user_id FROM acked) a "
              "LEFT JOIN votes v USING (user_id) WHERE v.user_id IS NULL;\n")
    acked, missing = psql(script)[-2:]
    return int(acked), int(missing)


def per_contestant(sql):
    return {int(c): int(n) for c, n in (line.split("|") for line in psql(sql))}


def final_from_api():
    try:
        body = get_json(f"{API}/results/final")
    except urllib.error.HTTPError as e:
        return None, f"skipped ({e.code}: window open or still counting)"
    return {r["contestant_id"]: r["votes"] for r in body["results"]}, ""


def report(ok, text):
    print(f"{'✅' if ok else '❌'} {text}")
    return ok


def main():
    wait_for_drain()
    votes = per_contestant("SELECT contestant_id, count(*) FROM votes GROUP BY 1;")
    counters = per_contestant("SELECT contestant_id, sum(n) FROM counters GROUP BY 1;")
    acked, missing = unseen_acked_users()
    total_votes, total_counted = sum(votes.values()), sum(counters.values())
    print(f"acked users: {acked}, rows in votes: {total_votes}, sum of counters: {total_counted}")

    results = [
        report(missing == 0, f"nothing lost: {missing} acked users missing from votes"),
        report(votes == counters,
               f"nothing double-counted: counters - votes = {total_counted - total_votes}"
               + ("" if votes == counters else f", per contestant: "
                  f"{ {c: counters.get(c, 0) - votes.get(c, 0) for c in votes.keys() | counters.keys() if counters.get(c, 0) != votes.get(c, 0)} }")),
    ]
    final, note = final_from_api()
    if final is None:
        print(f"➖ final result: {note}")
    else:
        results.append(report(final == votes, "final result equals GROUP BY over votes"))
    sys.exit(0 if all(results) else 1)


if __name__ == "__main__":
    main()
