k6 `load/vote.js`, PROFILE=steady, RETRY=none, 40 s per step; server-side columns over the last 30 s of each step's load. CPU in cores.

| Offered/s | Confirmed in time/s | Timed out or failed | Not started | p99 client, ms | p99 ingest, ms | Accepted by ingest/s | Stored/s | In-flight max | Ingest busy after client, s | Ingest CPU (limit 2.25) | k6 CPU (limit 3) | k6 throttled, s/s |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 1,000 | 1,000 | 0 | 0 | 10 | 10 | 1,000 | 1,004 | 6 | 1 | 0.44 | 0.15 | 0.00 |
| 2,000 | 2,000 | 0 | 0 | 149 | 106 | 2,000 | 2,001 | 14 | 1 | 0.91 | 0.37 | 0.00 |
| 3,000 | 3,000 | 0 | 0 | 12 | 10 | 3,000 | 2,978 | 22 | 2 | 1.04 | 0.45 | 0.00 |
| 4,000 | 4,000 | 0 | 0 | 18 | 19 | 3,999 | 3,986 | 42 | 1 | 1.30 | 0.58 | 0.00 |
| 5,000 | 5,000 | 0 | 0 | 32 | 24 | 4,999 | 5,037 | 61 | 2 | 1.59 | 0.72 | 0.00 |
| 6,000 | 6,000 | 0 | 0 | 49 | 47 | 6,001 | 6,058 | 114 | 2 | 1.80 | 0.86 | 0.00 |
| 7,000 | 6,899 | 0 | 4,041 | 313 | 240 | 6,857 | 6,811 | 388 | 2 | 1.96 | 0.99 | 0.01 |
| 8,000 | 7,961 | 152 | 1,409 | 365 | 378 | 7,936 | 7,714 | 1600 | 1 | 1.92 | 1.17 | 0.13 |
