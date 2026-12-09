k6 `load/vote.js`, PROFILE=steady, RETRY=none, 40 s per step; server-side columns over the last 30 s of each step's load. CPU in cores.

| Offered/s | Confirmed in time/s | Timed out or failed | Not started | p99 client, ms | p99 ingest, ms | Accepted by ingest/s | Stored/s | In-flight max | Ingest busy after client, s | Ingest CPU (limit 2.25) | k6 CPU (limit 3) | k6 throttled, s/s |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 1,000 | 1,000 | 0 | 0 | 8 | 10 | 1,000 | 1,003 | 7 | 2 | 0.43 | 0.15 | 0.00 |
| 2,000 | 2,000 | 0 | 0 | 9 | 10 | 2,000 | 2,016 | 13 | 2 | 0.72 | 0.29 | 0.00 |
| 3,000 | 3,000 | 0 | 0 | 11 | 10 | 3,000 | 2,983 | 20 | 2 | 1.02 | 0.44 | 0.00 |
| 4,000 | 4,000 | 0 | 0 | 18 | 21 | 4,000 | 4,054 | 42 | 2 | 1.30 | 0.60 | 0.00 |
| 5,000 | 5,000 | 0 | 0 | 41 | 44 | 4,999 | 4,956 | 114 | 1 | 1.60 | 0.75 | 0.00 |
| 6,000 | 6,000 | 0 | 0 | 102 | 50 | 5,999 | 6,022 | 168 | 1 | 1.79 | 0.85 | 0.00 |
| 7,000 | 7,000 | 0 | 0 | 170 | 229 | 7,001 | 7,129 | 472 | 1 | 2.00 | 0.98 | 0.02 |
| 8,000 | 7,221 | 23,672 | 7,492 | 2000 | 479 | 7,193 | 7,160 | 1264 | 1 | 2.13 | 1.22 | 0.16 |
