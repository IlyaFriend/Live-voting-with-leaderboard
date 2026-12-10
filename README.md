# Live voting with a real-time leaderboard

Final project for the *Distributed Information Systems* course (NaUKMA): a distributed application
that accepts a burst of millions of votes in a few minutes and keeps a live leaderboard up to date.

The scenario is a televised contest in the style of a song competition. When the voting window opens,
viewers send millions of votes in about 10 minutes, and almost all of them go to two or three favourites.
The system has to accept every valid vote, count each user only once, and show results that lag behind
the real count by as little as possible.

## Subject area

### Domain

Live voting during a broadcast show. The audience votes for contestants during a short, fixed voting window;
the current standings are shown on screen and on a public web page while the window is open,
and the final result is announced right after it closes.

A **vote** is a pair *(user, contestant)* with a timestamp. A user is identified by a stable ID
(a phone number or an account) and may cast **one vote per contest**.

### Load profile

- **Volume:** about 5 million votes in a 10-minute window, about 8,000 votes/s on average,
  with peaks of 3–5× right after the window opens and just before it closes.
- **Writes and reads:** viewers send votes and watch the leaderboard in the app while the window is open,
  e.g. 50,000 viewers polling it every 2 s, so reading the leaderboard must not cost a query over all votes.
- **Skew:** votes follow a Zipf distribution. The top 2–3 contestants receive most of them,
  so their counters are hot keys.

## Problem statement

Build a distributed system that accepts votes during the voting window, counts each user once,
and serves a leaderboard that stays close to the true count, under the load described above.

### Functional requirements

1. Accept a vote `(user_id, contestant_id)` while the voting window is open; reject it outside the window
   or for an unknown contestant.
2. Accept only the first vote of each user. A repeated vote, including a client retry, must not change the count.
3. Return the current leaderboard: contestants with their vote counts, ordered by count,
   and the time the snapshot was taken.
4. After the window closes, return the final result, which must equal the exact number of unique accepted votes.

### Non-functional requirements

| Requirement | Target |
|---|---|
| Ingestion throughput | ≥ 10,000 votes/s sustained, ≥ 30,000 votes/s peak (prototype on one machine in Docker) |
| Vote acknowledgement latency | p99 ≤ 100 ms |
| Leaderboard freshness | snapshot lags the accepted votes by ≤ 2 s under peak load |
| Durability | an acknowledged vote is never lost |
| Exactly-once counting | no vote counted twice, including after retries and component restarts |
| Availability | ingestion keeps working when one counter worker or the aggregator fails |

The leaderboard is **eventually consistent**: during the window it may lag slightly behind the accepted votes.
The final result must be **exact**.

### Main difficulties

- A single counter for a popular contestant is a hot key: every vote for it goes to the same place.
- The duplicate check runs on every vote, at peak write rate.
- Faster leaderboard updates cost more work per vote; the system has to find a balance between freshness and throughput.

### Questions the load test must answer

1. How much throughput does one counter per contestant give under Zipf traffic, compared with N sharded counters,
   and how does it change with N?
2. How far does the leaderboard lag behind the accepted votes at different load levels and aggregation intervals?
3. What happens to throughput, lag and correctness when a component fails during the window?

### Out of scope

Authentication and anti-fraud (bots, fake accounts), a production UI, deployment across several data centres.

## Docs

- [Architecture, decisions and the shared contract](docs/ARCHITECTURE.md)
- [Plan: scenarios, failure matrix, measurements, who does what](docs/PLAN.md)
- [Results: requirements against measurements, every decision and what happens without it](docs/RESULTS.md)
- [Presentation for the defence (PowerPoint, in Ukrainian)](docs/live-voting-presentation.pptx)
- [Scenario template](scenarios/README.md)

## Run

```bash
docker compose up -d --build        # system + Prometheus (:9090) + Grafana (:3000, admin/admin)
docker compose run --rm k6 run -e PROFILE=steady -e RATE=1000 /load/vote.js
```

Dashboard: http://localhost:3000/d/voting?kiosk
