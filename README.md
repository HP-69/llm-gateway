# LLM Gateway

Admission control for LLM inference. When more requests arrive than the model servers can handle, which ones should run, wait or be turned away?

**[Live replay demo](https://hp-69.github.io/llm-gateway/demo/)** (recorded results, not a live gateway)

## Features

- Streaming responses, with each request ending in exactly one state
- Retry on another backend only before the first token is sent
- Generation is cancelled when a streaming client disconnects
- Four scheduling policies
- Per-tenant tokens-per-minute budgets, in memory or Redis, that fail closed

```mermaid
flowchart LR
    C[Client] --> B[Tenant budget] --> S[Scheduler] --> G[Gateway] --> M[Model servers]
```

## Policies

| Policy | Rule |
|---|---|
| `fifo` | Admit everything |
| `concurrency` | Fixed number of running requests and a bounded queue |
| `tokens` | Cap the combined `max_tokens` of running requests |
| `deadline` | Earliest deadline first; reject requests predicted to miss |

## Results

Simulated backend, one machine, mean of 3 seeds.

| Policy | On-time requests/s | p99 latency, completed (s) | Rejected |
|---|---|---|---|
| deadline | 43.8 | 1.46 | 14% |
| concurrency | 20.6 | 2.61 | 39% |
| fifo | 16.6 | 5.27 | 0% |
| tokens | 6.7 | 3.78 | 59% |

**Read with care.** Policy limits were not tuned. On-time throughput counts requests, so a policy can score higher by rejecting long ones, and rejection by request length has not been measured.

## Quick start

Needs Python 3.12 or newer.

```bash
python -m venv .venv
source .venv/bin/activate      # Windows: .venv\Scripts\activate
python -m pip install -r requirements.txt
python -m pytest               # 17 tests
python -m bench.run            # rewrites results/ and demo/data.js
```

To run the services, use two terminals:

```bash
python -m uvicorn --factory fake_backend.app:app_from_env --port 9001
python -m uvicorn --factory gateway.app:app_from_env --port 8000
```

Then open http://127.0.0.1:8000/docs.

## Layout

| Path | Contents |
|---|---|
| `gateway/` | API, request lifecycle, policies, budgets |
| `fake_backend/` | Simulated model server with delays and failures |
| `bench/` | Overload experiment |
| `tests/` | Lifecycle, gateway and policy tests |
| `demo/` | Replay page |

## Limitations

- The llama.cpp and Docker Compose setup is untested.
- The output-length predictor is a rolling quantile, not a trained model.
- Request records and scheduler state are per process, and records are never evicted.
- Disconnects while a request is queued are not detected.
- There is no authentication; the `x-tenant` header is trusted.
