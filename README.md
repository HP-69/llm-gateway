# LLM Gateway
Admission control for LLM inference: which requests to run, queue or reject under overload.

**Question:** do token- and deadline-aware policies serve more requests on time than simple limits?

- Streaming, one terminal state per request, retry only before the first token, cancel on disconnect
- Four policies: `fifo`, `concurrency`, `tokens`, `deadline`
- Per-tenant token budgets (memory or Redis), failing closed

## Run
    pip install -r requirements.txt
    python -m pytest
    python -m bench.run     # rewrites results/ and demo/data.js

Open `demo/index.html` to replay a run. With a GGUF model at `models/model.gguf`: `docker compose up --build`.

## Results
See [results/RESULTS.md](results/RESULTS.md). These are from a simulated backend, not a real model.

## Limits
- llama.cpp and Docker setup are untested; token counts there are approximate (stream chunks).
- The length predictor is a rolling quantile, not a trained model.
- Scheduler and request records are per process; records are never evicted.
- Disconnects while queued are not detected. No authentication: `x-tenant` is trusted.
- `token_time` is hand-set for the simulator and must be calibrated for a real model.
- Policy limits are untuned: the `tokens` result reflects a budget of 450, not token budgeting in general.
- Goodput counts requests, so shedding long ones can raise it. Rejection by request length is not yet measured.
