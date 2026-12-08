"""B-tree (Postgres) vs LSM (RocksDB) on the vote log. Scenario #9, owner: A. Lecture: L3.

Both engines get the same stream: N votes with random user ids (random key order, as real phone numbers or
account ids arrive), DUP_SHARE of them re-sent by a user who already voted, written in batches of BATCH with
"first write wins":
  Postgres: INSERT ... SELECT FROM unnest(...) ON CONFLICT (user_id) DO NOTHING, one commit per batch
  RocksDB:  multi-get the batch, put the keys that are not there yet, one WriteBatch per batch
Durability is the same: every batch is fsynced (Postgres commit, RocksDB WriteOptions.sync = True).

Measured per engine: insert rate over time, bytes physically written (write amplification), size on disk,
point-lookup latency. Postgres runs in its own container and is reached over the network, so its lookup
latency includes a round trip; RocksDB is embedded. Compare the shape of the insert rate and the write
amplification, not the absolute lookup numbers.

Run: docker compose --profile bench run --rm bench-lsm    (env: N, BATCH, DUP_SHARE, LOOKUPS, ENGINES)
"""
import json
import os
import random
import shutil
import statistics
import subprocess
import time

import psycopg

N = int(os.environ.get("N", "5000000"))
BATCH = int(os.environ.get("BATCH", "1000"))
DUP_SHARE = float(os.environ.get("DUP_SHARE", "0.05"))
LOOKUPS = int(os.environ.get("LOOKUPS", "20000"))
ENGINES = os.environ.get("ENGINES", "postgres,rocksdb").split(",")
PG_DSN = os.environ.get("PG_DSN", "postgresql://vote:vote@localhost:5432/vote")
ROCKS_DIR = os.environ.get("ROCKS_DIR", "/data/rocksdb")
OUT_DIR = os.environ.get("OUT_DIR", "/results")
SAMPLES = 100   # points on the insert-rate curve
KEY_BYTES = 17  # "u" + 16 hex digits
VALUE_BYTES = 4


def user_id(i: int) -> str:
    """Sequential i -> random-looking 64-bit id (splitmix64), so keys arrive in random order."""
    z = (i + 0x9E3779B97F4A7C15) & 0xFFFFFFFFFFFFFFFF
    z = ((z ^ (z >> 30)) * 0xBF58476D1CE4E5B9) & 0xFFFFFFFFFFFFFFFF
    z = ((z ^ (z >> 27)) * 0x94D049BB133111EB) & 0xFFFFFFFFFFFFFFFF
    return f"u{z ^ (z >> 31):016x}"


def batches():
    """Same stream for both engines: (user_ids, contestant_ids) per batch, ~DUP_SHARE re-sent users."""
    rng = random.Random(42)
    ids, cids = [], []
    for i in range(N):
        uid = user_id(rng.randrange(i)) if i and rng.random() < DUP_SHARE else user_id(i)
        ids.append(uid)
        cids.append(rng.randrange(1, 27))
        if len(ids) == BATCH:
            yield ids, cids
            ids, cids = [], []
    if ids:
        yield ids, cids


def lookup_keys() -> list[str]:
    rng = random.Random(7)
    return [user_id(rng.randrange(N)) for _ in range(LOOKUPS)]


def percentiles(samples_s: list[float]) -> dict:
    q = statistics.quantiles(samples_s, n=100)
    return {"p50_us": round(q[49] * 1e6, 1), "p99_us": round(q[98] * 1e6, 1)}


def run_inserts(insert_batch) -> tuple[list, float]:
    curve, done, start = [], 0, time.perf_counter()
    step = max(1, N // SAMPLES)
    next_mark, last_t, last_done = step, start, 0
    for ids, cids in batches():
        insert_batch(ids, cids)
        done += len(ids)
        if done >= next_mark or done == N:
            now = time.perf_counter()
            curve.append({"rows": done, "elapsed_s": round(now - start, 3),
                          "rows_per_s": round((done - last_done) / (now - last_t))})
            last_t, last_done, next_mark = now, done, next_mark + step
    return curve, time.perf_counter() - start


# --- Postgres (B-tree) --------------------------------------------------------------

def pg_written_bytes(cur) -> int:
    """WAL + relation pages written by any backend (pg_stat_io, PG 16+)."""
    cur.execute("SELECT wal_bytes FROM pg_stat_wal")
    wal = int(cur.fetchone()[0])
    cur.execute("SELECT coalesce(sum(writes * op_bytes), 0) FROM pg_stat_io WHERE object = 'relation'")
    return wal + int(cur.fetchone()[0])


def bench_postgres() -> dict:
    with psycopg.connect(PG_DSN, autocommit=True) as conn, conn.cursor() as cur:
        cur.execute("DROP TABLE IF EXISTS bench_votes")
        cur.execute("CREATE TABLE bench_votes (user_id text PRIMARY KEY, contestant_id int NOT NULL)")
        cur.execute("CHECKPOINT")
        before = pg_written_bytes(cur)

        def insert(ids, cids):
            cur.execute("INSERT INTO bench_votes SELECT * FROM unnest(%s::text[], %s::int[]) "
                        "ON CONFLICT (user_id) DO NOTHING", (ids, cids))

        curve, total_s = run_inserts(insert)
        cur.execute("CHECKPOINT")   # flush dirty pages, so the data pages count as written
        written = pg_written_bytes(cur) - before
        cur.execute("SELECT count(*), pg_total_relation_size('bench_votes') FROM bench_votes")
        rows, size = cur.fetchone()

        lat = []
        for key in lookup_keys():
            t = time.perf_counter()
            cur.execute("SELECT contestant_id FROM bench_votes WHERE user_id = %s", (key,), prepare=True)
            cur.fetchone()
            lat.append(time.perf_counter() - t)
        cur.execute("DROP TABLE bench_votes")
    return {"rows": rows, "total_s": total_s, "bytes_written": written, "size_bytes": size,
            "lookup": percentiles(lat), "curve": curve}


# --- RocksDB (LSM) --------------------------------------------------------------------

def proc_write_bytes() -> int:
    """Bytes this process (incl. RocksDB flush/compaction threads) sent to the block device."""
    with open("/proc/self/io") as f:
        return int(next(line for line in f if line.startswith("write_bytes")).split()[1])


def dir_size(path: str) -> int:
    return int(subprocess.check_output(["du", "-sb", path]).split()[0])


def bench_rocksdb() -> dict:
    from rocksdict import Options, Rdict, WriteBatch, WriteOptions

    shutil.rmtree(ROCKS_DIR, ignore_errors=True)
    opt = Options(raw_mode=True)
    opt.create_if_missing(True)
    db = Rdict(ROCKS_DIR, opt)
    wo = WriteOptions()
    wo.sync = True
    db.set_write_options(wo)
    before = proc_write_bytes()

    def insert(ids, cids):
        keys = [k.encode() for k in ids]
        existing = db.get(keys)
        wb, seen = WriteBatch(raw_mode=True), set()
        for key, cid, old in zip(keys, cids, existing):
            if old is None and key not in seen:
                wb.put(key, cid.to_bytes(VALUE_BYTES, "little"))
                seen.add(key)
        db.write(wb)

    curve, total_s = run_inserts(insert)
    db.flush()          # memtable -> SST, like the Postgres checkpoint
    time.sleep(5)       # let a running background compaction finish
    written = proc_write_bytes() - before
    size = dir_size(ROCKS_DIR)
    rows = sum(1 for _ in db.keys())

    lat = []
    for key in lookup_keys():
        k = key.encode()
        t = time.perf_counter()
        db.get(k)
        lat.append(time.perf_counter() - t)
    db.close()
    shutil.rmtree(ROCKS_DIR, ignore_errors=True)
    return {"rows": rows, "total_s": total_s, "bytes_written": written, "size_bytes": size,
            "lookup": percentiles(lat), "curve": curve}


def main():
    print(f"N={N} BATCH={BATCH} DUP_SHARE={DUP_SHARE} engines={ENGINES}", flush=True)
    results = {"params": {"N": N, "BATCH": BATCH, "DUP_SHARE": DUP_SHARE, "LOOKUPS": LOOKUPS}}
    for engine in ENGINES:
        print(f"{engine}: inserting ...", flush=True)
        r = {"postgres": bench_postgres, "rocksdb": bench_rocksdb}[engine]()
        logical = r["rows"] * (KEY_BYTES + VALUE_BYTES)
        r["write_amplification"] = round(r["bytes_written"] / logical, 1)
        r["avg_rows_per_s"] = round(N / r["total_s"])
        results[engine] = r
        rates = [p["rows_per_s"] for p in r["curve"]]
        print(f"{engine}: {r['avg_rows_per_s']} rows/s (first 10% {round(statistics.mean(rates[:10]))}, "
              f"last 10% {round(statistics.mean(rates[-10:]))}), rows {r['rows']}, "
              f"written {r['bytes_written'] / 2**20:.0f} MiB (WA {r['write_amplification']}), "
              f"size {r['size_bytes'] / 2**20:.0f} MiB, lookup {r['lookup']}", flush=True)
    os.makedirs(OUT_DIR, exist_ok=True)
    path = os.path.join(OUT_DIR, f"bench_lsm_{N}.json")
    with open(path, "w") as f:
        json.dump(results, f, indent=1)
    print("saved", path)


if __name__ == "__main__":
    main()
