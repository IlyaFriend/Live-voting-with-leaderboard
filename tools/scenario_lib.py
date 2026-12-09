"""Shared helpers for scenarios/*/run.py: drive docker compose, load, measure, and render the dashboard.

Host requirements: Docker, Python 3, Pillow (only for GIFs).
"""
import base64
import json
import os
import subprocess
import sys
import time
import urllib.parse
import urllib.error
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def _dotenv():
    """Host ports can be moved in a local .env (GRAFANA_PORT, PROMETHEUS_PORT), the same file compose reads."""
    try:
        with open(os.path.join(ROOT, ".env")) as f:
            return dict(l.strip().split("=", 1) for l in f if "=" in l and not l.lstrip().startswith("#"))
    except FileNotFoundError:
        return {}


_ENV = {**_dotenv(), **os.environ}
GRAFANA = f"http://localhost:{_ENV.get('GRAFANA_PORT', '3000')}"
PROMETHEUS = f"http://localhost:{_ENV.get('PROMETHEUS_PORT', '9090')}"
API = "http://localhost:8080"
AUTH = "Basic " + base64.b64encode(b"admin:admin").decode()

# Dashboard panel ids (infra/grafana/dashboards/voting.json).
PANEL = {
    "votes_rate": 1, "ingest_latency": 2, "lag_seconds": 3, "lag_votes": 4, "acked_vs_counted": 5,
    "ingest_outcomes": 6, "cpu": 7, "pg_connections": 8, "kafka_lag": 9, "leaderboard_reads": 10,
    "ingest_inflight": 11, "worker_batch": 12, "throttling": 13, "pg_waits": 14, "leaderboard_latency": 15,
    "served_lag": 16, "votes_stored": 17,
}


def log(msg):
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)


def compose(*args, env=None, capture=False, check=True):
    out = subprocess.run(["docker", "compose", *args], cwd=ROOT, env={**os.environ, **(env or {})},
                         capture_output=capture, text=True)
    if check and out.returncode != 0:
        sys.exit(f"docker compose {' '.join(args)} failed:\n{out.stderr if capture else ''}")
    return out.stdout if capture else None


def up(*services, **flags):
    """Recreate services with the given flags; every other flag goes back to its default."""
    compose("up", "-d", "--wait", *services, env={k: str(v) for k, v in flags.items()}, capture=True)


def psql(sql):
    out = compose("exec", "-T", "postgres", "psql", "-U", "vote", "-At", "-c", sql, capture=True)
    return [line for line in out.splitlines() if line]


def psql_script(sql):
    """Run a script through stdin: each statement in its own transaction, so procedures may COMMIT."""
    out = subprocess.run(["docker", "compose", "exec", "-T", "postgres", "psql", "-U", "vote", "-At",
                          "-v", "ON_ERROR_STOP=1"], input=sql, cwd=ROOT, capture_output=True, text=True)
    if out.returncode != 0:
        sys.exit(f"psql failed:\n{out.stderr}")
    return [line for line in out.stdout.splitlines() if line]


def prom(query, at=None):
    """Instant query, now or at the Unix time `at`."""
    params = {"query": query, **({"time": f"{at:.3f}"} if at else {})}
    url = f"{PROMETHEUS}/api/v1/query?" + urllib.parse.urlencode(params)
    with urllib.request.urlopen(url, timeout=10) as r:
        result = json.load(r)["data"]["result"]
    return float(result[0]["value"][1]) if result else None


def annotate(text):
    req = urllib.request.Request(f"{GRAFANA}/api/annotations", method="POST",
                                 data=json.dumps({"text": text, "tags": ["scenario"]}).encode(),
                                 headers={"Content-Type": "application/json", "Authorization": AUTH})
    urllib.request.urlopen(req, timeout=10).close()
    log(f"annotation: {text}")


class Background(subprocess.Popen):
    """A background `docker compose run` (producer or k6 viewers). The CLI doesn't pass SIGTERM on to the
    container, so stopping it alone would leave the load running into the next scenario: terminate() stops
    the container itself."""

    def __init__(self, cmd, name, **kwargs):
        super().__init__(cmd, **kwargs)
        self.container = name

    def terminate(self):
        subprocess.run(["docker", "stop", "-t", "5", self.container], capture_output=True)
        self.wait()


def produce(votes, rate, dup=0.0, background=False, **env):
    """Votes through dev_produce (stand-in for ingest). Returns a Background when background=True."""
    name = f"producer-{now_ms()}"
    cmd = ["docker", "compose", "run", "--rm", "--name", name, "-v", "./data/acks:/acks", "worker",
           "python", "dev_produce.py", "--votes", str(votes), "--rate", str(rate), "--dup", str(dup)]
    log(f"producing {votes} votes at {rate}/s")
    if background:
        return Background(cmd, name, cwd=ROOT, env={**os.environ, **env},
                          stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    subprocess.run(cmd, cwd=ROOT, env={**os.environ, **env}, check=True, capture_output=True)


def wait_final(timeout=30):
    """After recreating the aggregator nginx may still send the first requests to the old container (502):
    wait until /results/final answers, so check_invariants compares the final result too."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            urllib.request.urlopen(f"{API}/results/final", timeout=2)
            return
        except urllib.error.HTTPError as e:
            if e.code not in (502, 503, 504):
                return
        except OSError:
            pass
        time.sleep(1)


def voters(rate, profile="steady", duration_s=None, log_path=None, **opts):
    """k6 voters through nginx -> ingest (load/vote.js), in the background: the real HTTP path, unlike produce().
    opts become `-e NAME=value` (RETRY, TIMEOUT_MS, MAX_ATTEMPTS, DUP_SHARE, ...). With log_path the k6 summary
    is written there."""
    name = f"voters-{now_ms()}"
    env = {"PROFILE": profile, "RATE": rate, **({"DURATION": f"{duration_s}s"} if duration_s else {}), **opts}
    # No k6 log: it writes a warning per failed request, and in a retry storm that alone takes k6 to its CPU limit.
    cmd = ["docker", "compose", "run", "--rm", "--name", name, "k6", "run", "-q", "--log-output=none"]
    for k, v in env.items():
        cmd += ["-e", f"{k}={v}"]
    cmd.append("/load/vote.js")
    log(f"voters: {profile} at {rate}/s {opts or ''}")
    out = open(log_path, "w") if log_path else subprocess.DEVNULL
    return Background(cmd, name, cwd=ROOT, stdout=out, stderr=subprocess.STDOUT)


def broker_lag():
    out = compose("exec", "-T", "redpanda", "rpk", "group", "describe", "counters", capture=True, check=False)
    for line in (out or "").splitlines():
        if line.startswith("TOTAL-LAG"):
            return int(line.split()[1])
    return None


def wait_drain(timeout=600):
    deadline, zeros = time.time() + timeout, 0
    while time.time() < deadline:
        zeros = zeros + 1 if broker_lag() == 0 else 0
        if zeros == 2:
            return
        time.sleep(1)
    sys.exit("queue did not drain")


def counted_total():
    rows = psql("SELECT coalesce(sum(n), 0) FROM counters")
    return int(rows[0])


def stop_leftover_load():
    """Stop producers and viewers left running by an interrupted scenario, so they can't leak into this one."""
    out = subprocess.run(["docker", "ps", "-q", "--filter", "name=producer-", "--filter", "name=readers-",
                          "--filter", "name=voters-"],
                         capture_output=True, text=True).stdout.split()
    if out:
        log(f"stopping {len(out)} leftover load container(s)")
        subprocess.run(["docker", "stop", "-t", "5", *out], capture_output=True)


def reset():
    """Empty tables, Redis and ack logs, so each run starts from zero. The queue must be drained first."""
    stop_leftover_load()
    wait_drain()
    psql("TRUNCATE votes, counters")
    compose("exec", "-T", "redis", "redis-cli", "FLUSHALL", capture=True)
    for name in os.listdir(os.path.join(ROOT, "data/acks")):
        # Truncate rather than delete: ingest replicas keep their log open in append mode.
        open(os.path.join(ROOT, "data/acks", name), "w").close()
    log("state reset")


def now_ms():
    return int(time.time() * 1000)


def render(panels, from_ms, to_ms, out_dir, width=1000, height=380, theme="light"):
    """Save one PNG per panel name for the given time range; returns the paths."""
    os.makedirs(out_dir, exist_ok=True)
    paths = []
    for name in panels:
        query = urllib.parse.urlencode({"orgId": 1, "panelId": PANEL[name], "from": from_ms, "to": to_ms,
                                        "width": width, "height": height, "tz": "UTC", "theme": theme})
        req = urllib.request.Request(f"{GRAFANA}/render/d-solo/voting/live-voting?{query}",
                                     headers={"Authorization": AUTH})
        path = os.path.join(out_dir, f"{name}.png")
        with urllib.request.urlopen(req, timeout=120) as r, open(path, "wb") as f:
            f.write(r.read())
        paths.append(path)
    log(f"rendered {len(paths)} panels to {os.path.relpath(out_dir, ROOT)}")
    return paths


def _plot_bottom(img):
    """Top of the legend block minus the x-axis labels. Legend rows are found from the bottom up by their
    saturated colour swatches in the left margin (axis labels are grey); a gap over 30 px ends the block."""
    def has_swatch(y):
        return any(max(px) - min(px) > 80 for px in (img.getpixel((x, y)) for x in range(12, 22)))

    legend_top, last_seen = None, img.height
    for y in range(img.height - 1, img.height // 2, -1):
        if has_swatch(y):
            legend_top, last_seen = y, y
        elif last_seen - y > 30 and legend_top is not None:
            break
    return (legend_top or img.height) - 32


def reveal_gif(pngs, gif_path, frames=48, frame_ms=90, hold_ms=2500):
    """Stack panel PNGs and reveal them left to right on fixed axes: a time-lapse of the run."""
    from PIL import Image, ImageDraw

    panels = [Image.open(p).convert("RGB") for p in pngs]
    width, heights = panels[0].width, [p.height for p in panels]
    background = panels[0].getpixel((width - 3, 40))
    bottoms = [_plot_bottom(p) for p in panels]
    sheet = Image.new("RGB", (width, sum(heights)), background)
    for i, p in enumerate(panels):
        sheet.paste(p, (0, sum(heights[:i])))
    plot_left, title_h = 45, 32   # layout of a Grafana time series panel
    images = []
    for k in range(frames + 1):
        frame = sheet.copy()
        x = plot_left + (width - plot_left) * k // frames
        draw = ImageDraw.Draw(frame)
        for i, bottom in enumerate(bottoms):
            top = sum(heights[:i])
            draw.rectangle([x, top + title_h, width, top + bottom], fill=background)
        images.append(frame)
    images[0].save(gif_path, save_all=True, append_images=images[1:], loop=0,
                   duration=[frame_ms] * frames + [hold_ms], optimize=True)
    log(f"gif: {os.path.relpath(gif_path, ROOT)}")


def publish(here, started, finished, panels, gif_panels):
    """Remember the run's time range (for re-rendering with --render) and save PNGs + a GIF next to run.py."""
    with open(os.path.join(here, "run.json"), "w") as f:
        json.dump({"from": started, "to": finished}, f)
    pngs = dict(zip(panels, render(panels, started, finished, here)))
    reveal_gif([pngs[p] for p in gif_panels], os.path.join(here, "recording.gif"))


def rerender_if_asked(here, panels, gif_panels):
    """`run.py --render` re-renders the last run without running it again."""
    if "--render" not in sys.argv:
        return False
    with open(os.path.join(here, "run.json")) as f:
        run = json.load(f)
    publish(here, run["from"], run["to"], panels, gif_panels)
    return True


def preload_votes(n):
    """Insert n votes straight into Postgres (skewed like Zipf), with matching counters: a show already
    well under way, so count(*) has real work to do. Bypasses Kafka and the ack log on purpose."""
    psql(f"""INSERT INTO votes (user_id, contestant_id, vote_id, voted_at)
             SELECT 'pre-' || g, 1 + floor(26 * power(random(), 3))::int, gen_random_uuid(), now()
             FROM generate_series(1, {n}) g;
             INSERT INTO counters (contestant_id, shard, n)
             SELECT contestant_id, 0, count(*) FROM votes GROUP BY 1
             ON CONFLICT (contestant_id, shard) DO UPDATE SET n = counters.n + EXCLUDED.n;
             ANALYZE votes;""")
    compose("exec", "-T", "redis", "redis-cli", "INCRBY", "stats:acked_total", str(n), capture=True)
    log(f"preloaded {n} votes")


def readers(rate, duration_s):
    """k6 viewers polling GET /leaderboard in the background (scenarios/readers.js)."""
    name = f"readers-{now_ms()}"
    cmd = ["docker", "compose", "run", "--rm", "--name", name, "k6", "run", "-e", f"READ_RATE={rate}",
           "-e", f"DURATION={duration_s}s", "/scenarios/readers.js"]
    log(f"readers: {rate} req/s for {duration_s}s")
    return Background(cmd, name, cwd=ROOT, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def read_storm(here, bad_mode, bad_flags=None, preload=2_000_000, write_rate=2000, read_rate=300,
               phases=(60, 90, 90)):
    """Scenarios #1/#2: correct leaderboard -> bad_mode -> correct again, under steady writes and reads."""
    panels = ["leaderboard_reads", "leaderboard_latency", "cpu", "lag_seconds", "kafka_lag", "pg_connections"]
    gif_panels = ["leaderboard_reads", "cpu", "lag_seconds"]
    if rerender_if_asked(here, panels, gif_panels):
        return
    compose("up", "-d", "--wait", capture=True)
    up("aggregator")
    reset()
    preload_votes(preload)
    total = sum(phases)
    started = now_ms()
    writer = produce(write_rate * (total + 10), write_rate, background=True)
    reader = readers(read_rate, total)
    annotate("snapshot leaderboard (correct)")
    time.sleep(phases[0])
    up("aggregator", LEADERBOARD_MODE=bad_mode, **(bad_flags or {}))
    annotate(f"LEADERBOARD_MODE={bad_mode} ON")
    time.sleep(phases[1])
    up("aggregator")
    annotate(f"{bad_mode} OFF, back to snapshot")
    time.sleep(phases[2])
    reader.wait()
    writer.terminate()
    wait_drain()
    finished = now_ms()
    publish(here, started, finished + 5000, panels, gif_panels)


def check_invariants(here):
    """Run tools/check_invariants.py, save its output next to the scenario and return True if it passed."""
    out = subprocess.run([sys.executable, os.path.join(ROOT, "tools/check_invariants.py")],
                         cwd=ROOT, capture_output=True, text=True)
    lines = [l for l in (out.stdout + out.stderr).splitlines() if not l.startswith("waiting")]
    with open(os.path.join(here, "invariants.txt"), "w") as f:
        f.write("\n".join(lines) + "\n")
    log("invariants:\n" + "\n".join(lines))
    return out.returncode == 0
