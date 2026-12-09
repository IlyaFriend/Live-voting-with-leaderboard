"""Ceiling: the highest vote rate the correct system sustains on the demo laptop (owners: A + B).

Votes go the real way, k6 -> nginx -> ingest -> Kafka -> workers -> Postgres, in steps of rising rate, without
client retries (RETRY=none), so every failure shows. For each step we record what the client saw (votes
confirmed in time, timeouts, p99, iterations k6 couldn't start) and, over the last 30 s of the load itself, what
ingest accepted, how fast votes were stored and what the services spent (CPU, throttling). After the client is
done we wait for ingest to finish the requests it still holds and for the queue to drain before the next step.
Output: results.md, results.json, chart.png and dashboard panels.

python3 scenarios/ceiling/run.py            (about 7 minutes)
python3 scenarios/ceiling/run.py --render   (re-render the last run's images)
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
RATES = [1000, 2000, 3000, 4000, 5000, 6000, 7000, 8000]
STEP_S = 40
WINDOW_S = 30          # server-side metrics: the last 30 s of each step's load
IDLE_TIMEOUT_S = 120
IDLE_POLLS = 5
PANELS = ["votes_rate", "ingest_latency", "ingest_inflight", "cpu", "throttling", "kafka_lag"]
GIF_PANELS = ["votes_rate", "ingest_latency", "cpu"]
SERVICES = ["nginx", "ingest", "worker", "postgres", "redpanda", "k6"]
UNIT_MS = {"µs": 0.001, "us": 0.001, "ms": 1.0, "s": 1000.0}


def k6_step(rate: int) -> dict:
    run = subprocess.run(["docker", "compose", "run", "--rm", "--name", f"ceiling-{s.now_ms()}", "k6", "run",
                          "-e", "PROFILE=steady", "-e", f"RATE={rate}", "-e", f"DURATION={STEP_S}s",
                          "-e", "RETRY=none", "/load/vote.js"],
                         cwd=s.ROOT, capture_output=True, text=True)
    out = run.stdout + run.stderr

    def count(metric: str) -> int:
        m = re.search(rf"^\s*{metric}\.*: (\d+)", out, re.M)
        return int(m.group(1)) if m else 0

    p99 = re.search(r"^\s*http_req_duration\.*:.*?p\(99\)=([\d.]+)(µs|us|ms|s)\b", out, re.M)
    return {"ok": count("votes_ok"), "failed": count("votes_failed"), "dropped": count("dropped_iterations"),
            "p99_ms": float(p99.group(1)) * UNIT_MS[p99.group(2)] if p99 else 0.0}


def wait_ingest_idle() -> int:
    """Seconds until ingest holds no request: after a client gives up, ingest still finishes what it queued."""
    # Zero for IDLE_POLLS polls in a row: past the overload, requests still wait in nginx and in the listen backlog,
    # so one zero sample can come before the last of them reaches ingest (seen at 8,000 votes/s).
    start, zeros = time.time(), 0
    while time.time() - start < IDLE_TIMEOUT_S:
        zeros = zeros + 1 if (s.prom("sum(ingest_inflight)") or 0) == 0 else 0
        if zeros == IDLE_POLLS:
            return round(time.time() - start) - IDLE_POLLS + 1
        time.sleep(1)
    sys.exit("ingest did not go idle")


def measure(rate: int) -> dict:
    s.annotate(f"ceiling: {rate} votes/s")
    started = time.time()
    client = k6_step(rate)
    k6_s = round(time.time() - started)
    load_end = started + STEP_S          # anchor the server-side window to the load, not to when k6 exits

    def window(expr: str) -> float:
        return s.prom(expr, at=load_end) or 0.0

    def service(svc: str, metric: str) -> float:
        return round(window(f'sum(rate({metric}{{container_label_com_docker_compose_service="{svc}"}}'
                            f'[{WINDOW_S}s]))'), 2)

    row = {
        "rate": rate, **client, "k6_s": k6_s,
        "goodput": client["ok"] / STEP_S,
        "ingest_accepted_per_s": window(f'sum(rate(votes_received_total{{result="accepted"}}[{WINDOW_S}s]))'),
        "server_p99_ms": 1000 * window(f"histogram_quantile(0.99, sum by (le) "
                                       f"(rate(vote_latency_seconds_bucket[{WINDOW_S}s])))"),
        "inflight_max": window(f"max_over_time(sum(ingest_inflight)[{WINDOW_S}s:2s])"),
        "stored_per_s": window(f'sum(rate(pg_stat_user_tables_n_tup_ins{{relname="votes"}}[{WINDOW_S}s]))'),
        "cpu": {svc: service(svc, "container_cpu_usage_seconds_total") for svc in SERVICES},
        "throttled": {svc: service(svc, "container_cpu_cfs_throttled_seconds_total") for svc in SERVICES},
    }
    row["ingest_busy_after_s"] = wait_ingest_idle()
    s.wait_drain()
    s.log(f"result: {row}")
    return row


def chart(rows: list[dict], path: str) -> None:
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    rates = [r["rate"] for r in rows]
    fig, (left, right) = plt.subplots(1, 2, figsize=(10, 3.6))
    left.plot(rates, rates, "--", color="grey", label="offered")
    left.plot(rates, [r["goodput"] for r in rows], "o-", label="confirmed to the client in time")
    left.plot(rates, [r["ingest_accepted_per_s"] for r in rows], "^-", label="accepted by ingest")
    left.plot(rates, [r["stored_per_s"] for r in rows], "s-", label="stored by workers")
    left.set_xlabel("offered votes/s")
    left.set_ylabel("votes/s")
    left.legend(fontsize=8)
    left.set_title("Throughput")
    right.plot(rates, [r["p99_ms"] for r in rows], "o-", color="tab:red", label="at the client (k6)")
    right.plot(rates, [r["server_p99_ms"] for r in rows], "s-", color="tab:orange", label="inside ingest")
    right.axhline(100, ls=":", color="grey", label="target 100 ms")
    right.set_yscale("log")
    right.set_xlabel("offered votes/s")
    right.set_ylabel("ms (log scale)")
    right.set_title("POST /vote p99")
    right.legend(fontsize=8)
    fig.tight_layout()
    fig.savefig(path, dpi=150)


def write_results(rows: list[dict]) -> None:
    lines = ["| Offered/s | Confirmed in time/s | Timed out or failed | Not started | p99 client, ms | p99 ingest, ms "
             "| Accepted by ingest/s | Stored/s | In-flight max | Ingest busy after client, s "
             "| Ingest CPU (limit 2.25) | k6 CPU (limit 3) | k6 throttled, s/s |",
             "|---|---|---|---|---|---|---|---|---|---|---|---|---|"]
    lines += [f"| {r['rate']:,} | {r['goodput']:,.0f} | {r['failed']:,} | {r['dropped']:,} | {r['p99_ms']:.0f} | "
              f"{r['server_p99_ms']:.0f} | {r['ingest_accepted_per_s']:,.0f} | {r['stored_per_s']:,.0f} | "
              f"{r['inflight_max']:.0f} | {r['ingest_busy_after_s']} | {r['cpu']['ingest']:.2f} | "
              f"{r['cpu']['k6']:.2f} | {r['throttled']['k6']:.2f} |" for r in rows]
    with open(os.path.join(HERE, "results.json"), "w") as f:
        json.dump(rows, f, indent=1)
    with open(os.path.join(HERE, "results.md"), "w") as f:
        f.write(f"k6 `load/vote.js`, PROFILE=steady, RETRY=none, {STEP_S} s per step; server-side columns over the "
                f"last {WINDOW_S} s of each step's load. CPU in cores.\n\n" + "\n".join(lines) + "\n")
    print("\n".join(lines))


def main() -> None:
    if s.rerender_if_asked(HERE, PANELS, GIF_PANELS):
        with open(os.path.join(HERE, "results.json")) as f:
            chart(json.load(f), os.path.join(HERE, "chart.png"))
        return
    s.compose("up", "-d", "--wait", capture=True)
    s.up("ingest", "worker", "aggregator")   # every flag back to its default
    s.reset()
    started = s.now_ms()
    rows = [measure(rate) for rate in RATES]
    finished = s.now_ms()
    write_results(rows)
    chart(rows, os.path.join(HERE, "chart.png"))
    s.up("aggregator", VOTING_OPEN="false")   # close the window so the checker compares the final result too
    wait_ingest_idle()
    s.check_invariants(HERE)
    s.up("aggregator")
    s.publish(HERE, started, finished + 5000, PANELS, GIF_PANELS)


if __name__ == "__main__":
    main()
