"""Lag grid: how far the leaderboard lags behind accepted votes, by aggregation interval and load (owner: B).

For each write rate, the aggregator is restarted with each AGG_INTERVAL_MS; after a warm-up we take, over
a measurement window, the p99 and mean lag of the leaderboard responses that k6 viewers received (age of the
data a viewer sees), the aggregation time, and the CPU the aggregator and Postgres spend.
Output: results.md and heatmap.png.

python3 scenarios/lag-grid/run.py
"""
import json
import os
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../../tools"))
import scenario_lib as s  # noqa: E402

HERE = os.path.dirname(os.path.abspath(__file__))
INTERVALS_MS = [100, 500, 1000, 2000, 5000]
RATES = [1000, 4000, 8000]
WARMUP_S, WINDOW_S = 8, 30
READ_RATE = 50   # viewers polling during the whole run; every response is a lag sample
PANELS = ["served_lag", "votes_rate", "cpu", "kafka_lag"]
GIF_PANELS = ["served_lag", "votes_rate", "cpu"]


def cpu(service):
    return s.prom(f'avg_over_time(sum(rate(container_cpu_usage_seconds_total'
                  f'{{container_label_com_docker_compose_service="{service}"}}[10s]))[{WINDOW_S}s:2s])') or 0


def measure(rate, interval_ms):
    s.up("aggregator", AGG_INTERVAL_MS=interval_ms)
    s.annotate(f"lag grid: {rate} votes/s, interval {interval_ms} ms")
    time.sleep(WARMUP_S + WINDOW_S)
    w = f"[{WINDOW_S}s]"
    return {
        "rate": rate, "interval_ms": interval_ms,
        "lag_p99_s": s.prom(f"histogram_quantile(0.99, sum by (le) (increase(leaderboard_served_lag_seconds_bucket{w})))"),
        "lag_mean_s": s.prom(f"sum(increase(leaderboard_served_lag_seconds_sum{w})) / sum(increase(leaderboard_served_lag_seconds_count{w}))"),
        "agg_ms": 1000 * (s.prom(f"rate(aggregation_seconds_sum[{WINDOW_S}s]) / rate(aggregation_seconds_count[{WINDOW_S}s])") or 0),
        "aggregator_cpu": cpu("aggregator"), "postgres_cpu": cpu("postgres"),
    }


def heatmap(rows, path):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    grid = [[next(r["lag_p99_s"] for r in rows if r["rate"] == rate and r["interval_ms"] == i) for i in INTERVALS_MS]
            for rate in RATES]
    fig, ax = plt.subplots(figsize=(7, 3.2))
    im = ax.imshow(grid, cmap="YlOrRd", aspect="auto")
    ax.set_xticks(range(len(INTERVALS_MS)), [f"{i} ms" for i in INTERVALS_MS])
    ax.set_yticks(range(len(RATES)), [f"{r}/s" for r in RATES])
    ax.set_xlabel("aggregation interval (AGG_INTERVAL_MS)")
    ax.set_ylabel("votes per second")
    for y, row in enumerate(grid):
        for x, v in enumerate(row):
            ax.text(x, y, f"{v:.2f} s", ha="center", va="center", fontsize=9,
                    color="white" if v > 0.6 * max(map(max, grid)) else "black")
    ax.set_title("p99 leaderboard lag: age of the data a viewer sees")
    fig.colorbar(im, ax=ax, label="seconds")
    fig.tight_layout()
    fig.savefig(path, dpi=150)


def write_results(rows):
    lines = ["| Votes/s | Interval, ms | Lag p99, s | Lag mean, s | Aggregation, ms | Aggregator CPU | Postgres CPU |",
             "|---|---|---|---|---|---|---|"]
    lines += [f"| {r['rate']} | {r['interval_ms']} | {r['lag_p99_s']:.2f} | {r['lag_mean_s']:.2f} | "
              f"{r['agg_ms']:.1f} | {r['aggregator_cpu']:.2f} | {r['postgres_cpu']:.2f} |" for r in rows]
    with open(os.path.join(HERE, "results.json"), "w") as f:
        json.dump(rows, f, indent=1)
    with open(os.path.join(HERE, "results.md"), "w") as f:
        f.write(f"Steady writes through dev_produce, {READ_RATE} viewer requests/s; lag measured on every response, "
                f"{WINDOW_S} s window per cell after {WARMUP_S} s warm-up.\n\n"
                + "\n".join(lines) + "\n")
    print("\n".join(lines))


def main():
    if s.rerender_if_asked(HERE, PANELS, GIF_PANELS):
        with open(os.path.join(HERE, "results.json")) as f:
            heatmap(json.load(f), os.path.join(HERE, "heatmap.png"))
        return
    s.compose("up", "-d", "--wait", capture=True)
    s.up("worker")
    s.reset()
    started, rows = s.now_ms(), []
    cell_s = WARMUP_S + WINDOW_S + 5
    viewers = s.readers(READ_RATE, len(RATES) * (cell_s * len(INTERVALS_MS) + 40))
    for rate in RATES:
        writer = s.produce(rate * (cell_s * len(INTERVALS_MS) + 15), rate, background=True)
        time.sleep(5)
        for interval in INTERVALS_MS:
            rows.append(measure(rate, interval))
            s.log(f"result: {rows[-1]}")
        writer.terminate()
        s.wait_drain()
    viewers.terminate()
    s.up("aggregator")
    write_results(rows)
    heatmap(rows, os.path.join(HERE, "heatmap.png"))
    s.publish(HERE, started, s.now_ms(), PANELS, GIF_PANELS)


if __name__ == "__main__":
    main()
