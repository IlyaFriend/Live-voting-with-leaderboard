40 batches of 250,000 rows, one commit per batch, Postgres limited to 2 CPU / 2 GB.

| Rows in table | Random keys, rows/s | Sequential keys, rows/s | Index size (random), MB |
|---|---|---|---|
| 0.25M | 292,749 | 544,853 | 19 |
| 2.50M | 201,605 | 560,885 | 191 |
| 5.00M | 279,090 | 495,219 | 383 |
| 10.00M | 69,863 | 569,710 | 766 |
