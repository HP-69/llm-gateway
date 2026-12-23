Simulated backend, one machine. Mean of 3 seeds (goodput range in brackets).

| Policy | On-time req/s | p99 s (completed) | Rejected |
|---|---|---|---|
| fifo | 8.3 (6.3-10.5) | 10.27 | 0% |
| concurrency | 8.3 (6.3-10.5) | 3.88 | 46% |
| tokens | 3.2 (1.0-5.8) | 4.93 | 68% |
| deadline | 23.8 (21.0-27.5) | 3.61 | 29% |
