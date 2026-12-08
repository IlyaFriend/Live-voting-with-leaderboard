"""Scenario #9 (L3): why a vote log wants an LSM-style store. Owner: B.

Inserts 10M votes into a B-tree-indexed table in batches, committing each batch, and records the insert
rate as the table grows. Two key orders:
  random      md5 of the id, like real user ids: every insert lands on a random leaf page of the index
  sequential  zero-padded counter of the same length: every insert lands on the rightmost leaf page
An LSM tree (Cassandra, ScyllaDB, RocksDB) writes a memtable and flushes it sequentially whatever the key
order, so its write rate doesn't depend on where the key falls. Output: results.md and chart.png.

python3 scenarios/09-write-path-lsm/run.py
"""
import json
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../../tools"))
import scenario_lib as s  # noqa: E402

HERE = os.path.dirname(os.path.abspath(__file__))
BATCH, BATCHES = 250_000, 40
SHARED_BUFFERS_MB = 512   # postgres -c shared_buffers in docker-compose.yml
# Both keys are 32 characters and both compute md5, so the only difference is the order the keys arrive in.
KEYS = {"random": "md5(g::text)", "sequential": "left(md5(g::text), 0) || lpad(g::text, 32, '0')"}

BENCH = """
DROP TABLE IF EXISTS bench_votes;
CREATE TABLE bench_votes (user_id text PRIMARY KEY, contestant_id int NOT NULL);
DO $$
DECLARE t0 timestamptz;
BEGIN
  FOR i IN 0..{batches} - 1 LOOP
    t0 := clock_timestamp();
    INSERT INTO bench_votes SELECT {key}, 1 FROM generate_series(i * {batch} + 1, (i + 1) * {batch}) g;
    COMMIT;
    INSERT INTO bench_results VALUES ('{variant}', (i + 1) * {batch},
      {batch} / extract(epoch FROM clock_timestamp() - t0), pg_relation_size('bench_votes_pkey') / 1e6);
    COMMIT;
  END LOOP;
END $$;
"""


def chart(rows, path):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    fig, ax = plt.subplots(figsize=(7, 3.4))
    for variant in KEYS:
        pts = [(r[1] / 1e6, r[2] / 1000) for r in rows if r[0] == variant]
        ax.plot(*zip(*pts), marker="o", markersize=3, label=f"{variant} keys")
    ax.set_xlabel("rows already in the table, millions")
    ax.set_ylim(bottom=0, top=max(r[2] for r in rows) / 1000 * 1.25)
    crossing = next((r[1] / 1e6 for r in rows if r[0] == "random" and r[3] > SHARED_BUFFERS_MB), None)
    if crossing:
        ax.axvline(crossing, color="grey", linestyle="--", linewidth=1)
        ax.text(crossing - 0.1, ax.get_ylim()[1] * 0.95, f"random-key index > shared_buffers ({SHARED_BUFFERS_MB} MB)",
                fontsize=8, color="grey", va="top", ha="right")
    ax.set_ylabel("insert rate, thousand rows/s")
    ax.set_title("B-tree primary key: insert rate as the table grows")
    ax.grid(alpha=0.3)
    ax.legend()
    fig.tight_layout()
    fig.savefig(path, dpi=150)


def main():
    if "--render" in sys.argv:
        with open(os.path.join(HERE, "results.json")) as f:
            return chart(json.load(f), os.path.join(HERE, "chart.png"))
    s.compose("up", "-d", "--wait", "postgres", capture=True)
    s.psql("DROP TABLE IF EXISTS bench_results; "
           "CREATE TABLE bench_results (variant text, rows_total bigint, rows_per_s float8, index_mb float8)")
    for variant, key in KEYS.items():
        s.log(f"inserting {BATCH * BATCHES} rows with {variant} keys")
        s.psql_script(BENCH.format(batches=BATCHES, batch=BATCH, key=key, variant=variant))
    rows = [(v, int(n), float(r), float(mb)) for v, n, r, mb in
            (line.split("|") for line in s.psql("SELECT * FROM bench_results ORDER BY variant, rows_total"))]
    s.psql("DROP TABLE bench_votes; DROP TABLE bench_results")
    with open(os.path.join(HERE, "results.json"), "w") as f:
        json.dump(rows, f)

    def at(variant, n):
        return next(r for r in rows if r[0] == variant and r[1] == n)
    checkpoints = [BATCH, BATCH * BATCHES // 4, BATCH * BATCHES // 2, BATCH * BATCHES]
    lines = ["| Rows in table | Random keys, rows/s | Sequential keys, rows/s | Index size (random), MB |", "|---|---|---|---|"]
    lines += [f"| {n / 1e6:.2f}M | {at('random', n)[2]:,.0f} | {at('sequential', n)[2]:,.0f} | {at('random', n)[3]:,.0f} |"
              for n in checkpoints]
    with open(os.path.join(HERE, "results.md"), "w") as f:
        f.write(f"{BATCHES} batches of {BATCH:,} rows, one commit per batch, Postgres limited to 2 CPU / 2 GB.\n\n"
                + "\n".join(lines) + "\n")
    print("\n".join(lines))
    chart(rows, os.path.join(HERE, "chart.png"))


if __name__ == "__main__":
    main()
