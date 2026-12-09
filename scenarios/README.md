# Scenarios

One folder per scenario: `NN-name/run.py` + `NN-name/README.md`. List, owners and priorities: [docs/PLAN.md](../docs/PLAN.md#scenarios).

## Running a scenario

Each scenario is `NN-name/run.py`, built on [`tools/scenario_lib.py`](../tools/scenario_lib.py): reset state, recreate a
service with flags, produce votes, start k6 readers, annotate Grafana, wait for the queue to drain, check the invariants,
and render the dashboard. A run writes its PNGs, `recording.gif` (a time-lapse of the panels) and `run.json` next to
`run.py`; `run.py --render` re-renders the last run without running it again.

```python
s.up("aggregator", LEADERBOARD_MODE="count_star")   # recreate with a flag; every other flag back to default
s.annotate("count_star ON")                          # red line on every panel
s.publish(HERE, started, finished, PANELS, GIF_PANELS)
```

Requirements on the host: Docker, Python 3, Pillow and matplotlib (only for images).

| Scenario | Owner | Run |
|---|---|---|
| [01 count(*) per request](01-count-star/) | B | `python3 scenarios/01-count-star/run.py` |
| [02 TTL cache stampede](02-ttl-cache-stampede/) | B | `python3 scenarios/02-ttl-cache-stampede/run.py` |
| [03 hot counter](03-hot-counter/) | B | `python3 scenarios/03-hot-counter/run.py` |
| [04 retry storm](04-retry-storm/) | A | `python3 scenarios/04-retry-storm/run.py` |
| [05 no dedup](05-no-dedup/) | A | `python3 scenarios/05-no-dedup/run.py` |
| [06 ack before write](06-ack-before-write/) | A | `python3 scenarios/06-ack-before-write/run.py` |
| [07 failures, ingest side](07-failures/) | A | `python3 scenarios/07-failures/run_a.py` |
| [07 failures, counting side](07-failures/) | B | `python3 scenarios/07-failures/run_b.py` |
| [08 hot partition](08-hot-partition/) | A | `python3 scenarios/08-hot-partition/run.py` |
| [09 write path, L3](09-write-path-lsm/) | B (part 1), A (part 2) | `python3 scenarios/09-write-path-lsm/run.py`; `docker compose --profile bench run --rm bench-lsm` |
| [lag grid](lag-grid/) | B | `python3 scenarios/lag-grid/run.py` |
| [ceiling](ceiling/) | A + B | `python3 scenarios/ceiling/run.py` |

Notes:
- `s.reset()` empties `votes`, `counters`, Redis and `data/acks/` after the queue drains, so runs don't affect each other.
- Background load (`s.produce(..., background=True)`, `s.readers`) runs in named containers and is stopped with
  `docker stop`: `docker compose run` doesn't pass a stop signal on to the container. `s.reset()` also stops any
  producer or viewers left over from an interrupted run.
  From scratch: `docker compose down -v`, then delete `data/acks/`.
- `docker kill` and `docker compose kill` bypass the restart policy, so a killed container stays down until
  `docker compose start <service>`. Failure scenarios rely on this to decide when a service comes back.
- B's scenarios (01, 02, 03, 07, lag grid) produce votes with `services/worker/dev_produce.py`, which writes Zipf
  votes with duplicates straight to Kafka, the ack log and `stats:acked_total`, the way ingest does:
  `docker compose run --rm -v ./data/acks:/acks worker python dev_produce.py --votes 200000 --rate 5000 --dup 0.1`.
  This is on purpose. Those scenarios test the counting and reading side, and ingest tops out at about 6,000
  votes/s on the demo laptop ([ceiling](ceiling/)), below the 8,000 votes/s and more that the lag grid and #3 need; going
  around it keeps the HTTP path from being the limit. The [ceiling](ceiling/) run sends k6 votes through the
  whole system, and the invariants hold there too.

## `README.md` template

```markdown
# NN. <Bad decision>

Decision we made instead: ... Lecture: L?

## What breaks
<Mermaid diagram: base flow with the broken path in red>

## Recording
![](recording.gif)

## Numbers
| Metric | Correct | Anti-pattern |
|---|---|---|

## Invariants
✅/❌ output of check_invariants.py (`invariants.txt`)

## Why
Two or three sentences: the mechanism and what fixes it.
```

Red path in Mermaid: `linkStyle 2 stroke:red,stroke-width:3px;` and `style PG fill:#fdd,stroke:red;`.
