8 workers, each run drained from a pre-filled queue. Mean transaction time from `worker_batch_seconds`
(sum / count over the run).

| Shards | Batch | Votes | Votes/s | Mean transaction, ms | Max sessions waiting on a lock |
|---|---|---|---|---|---|
| 1 | 1 | 100,000 | 4,857 | 1.03 | 2 |
| 4 | 1 | 100,000 | 6,061 | 0.90 | 1 |
| 16 | 1 | 100,000 | 6,220 | 0.90 | 0 |
| 64 | 1 | 100,000 | 5,283 | 0.84 | 0 |
| 1 | 500 | 1,500,000 | 142,894 | one batch of up to 500 | 2 |

An earlier run on battery power (slower commits) gave 2,332 / 3,787 / 3,470 / 4,262 votes/s and 94,065 with
batching; the mean transaction was 1.9 ms with one shard against 1.2 ms with 64.
