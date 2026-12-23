import os
from contextlib import asynccontextmanager

import anyio
import httpx
from fastapi import FastAPI, Header, HTTPException
from fastapi.responses import JSONResponse, StreamingResponse
from pydantic import BaseModel, Field

from .lifecycle import Request, State
from .policies import Budget, Predictor, Rejected, Scheduler


class Completion(BaseModel):
    prompt: str = Field(min_length=1)
    max_tokens: int = Field(default=64, ge=1)
    deadline: float = Field(default=30, gt=0)  # seconds


class ManagedStream(StreamingResponse):
    """Runs cleanup however the response ends, including client disconnect."""

    def __init__(self, content, cleanup, **kwargs):
        super().__init__(content, **kwargs)
        self.cleanup = cleanup

    async def __call__(self, scope, receive, send):
        try:
            await super().__call__(scope, receive, send)
        finally:
            with anyio.CancelScope(shield=True):
                await self.cleanup()


def create_app(backends: list[str], max_tokens_limit: int = 512, timeout: float = 30.0,
               policy="fifo", slots=4, token_budget=450, tenant_budget=10**9,
               redis=None, path="/generate") -> FastAPI:
    @asynccontextmanager
    async def lifespan(app):
        async with httpx.AsyncClient(
                timeout=timeout, limits=httpx.Limits(max_connections=None)) as client:
            app.state.client = client
            yield

    app = FastAPI(lifespan=lifespan)
    app.state.requests = {}  # in memory for now; lost on restart
    scheduler = Scheduler(policy, slots, budget=token_budget)
    predictor, budgets = Predictor(), Budget(tenant_budget, redis)
    turn = 0

    async def open_upstream(req: Request, body: dict) -> httpx.Response | None:
        """Try each backend once. Retrying is safe because no token has reached the client."""
        nonlocal turn
        start, turn = turn, turn + 1
        client = app.state.client
        for i in range(len(backends)):
            url = backends[(start + i) % len(backends)]
            req.attempts += 1
            try:
                upstream = await client.send(
                    client.build_request("POST", f"{url}{path}", json={**body, "stream": True}), stream=True)
            except httpx.HTTPError as exc:
                req.reason = type(exc).__name__
                continue
            if upstream.status_code == 200:
                req.reason = None
                return upstream
            req.reason = f"backend_{upstream.status_code}"
            await upstream.aclose()
        return None

    @app.post("/v1/completions")
    async def completions(body: Completion, x_tenant: str = Header(default="anonymous")):
        req = Request(x_tenant)
        app.state.requests[req.id] = req
        headers = {"x-request-id": req.id}

        if body.max_tokens > max_tokens_limit:
            req.move(State.REJECTED, "max_tokens_too_large")
            return JSONResponse({"error": req.reason}, status_code=429, headers=headers)

        key = ticket = None

        async def finish():
            if ticket is not None:
                scheduler.release(ticket)
            if req.state == State.COMPLETED:
                predictor.observe(req.tokens, body.max_tokens)
            if key is not None:
                await budgets.settle(key, max(0, body.max_tokens - req.tokens))

        try:
            key = await budgets.reserve(x_tenant, body.max_tokens)
            if key is None:
                raise Rejected("tenant_budget")
            ticket = await scheduler.acquire(
                body.max_tokens, predictor.predict(body.max_tokens), body.deadline)
            req.move(State.DISPATCHED)
            upstream = await open_upstream(req, body.model_dump(exclude={"deadline"}))
        except Rejected as exc:
            req.move(State.REJECTED, str(exc))
            await finish()
            return JSONResponse({"error": req.reason}, status_code=429, headers=headers)
        except BaseException:
            req.move(State.CANCELLED, "cancelled_before_stream")
            await finish()
            raise
        if upstream is None:
            req.move(State.FAILED)
            await finish()
            return JSONResponse({"error": req.reason}, status_code=502, headers=headers)

        async def relay():
            try:
                async for line in upstream.aiter_lines():
                    if line == "data: [DONE]":
                        if req.state == State.DISPATCHED:
                            req.move(State.STREAMING)
                        req.move(State.COMPLETED)
                        yield "data: [DONE]\n\n"
                        return
                    if line.startswith("data: "):
                        if req.state == State.DISPATCHED:
                            req.move(State.STREAMING)
                        req.tokens += 1
                        yield line + "\n\n"
                req.move(State.FAILED, "truncated_stream")
            except httpx.HTTPError as exc:
                req.move(State.FAILED, type(exc).__name__)

        async def cleanup():
            if not req.done:
                req.move(State.CANCELLED, "client_disconnected")
            await upstream.aclose()
            await finish()

        return ManagedStream(relay(), cleanup, media_type="text/event-stream", headers=headers)

    @app.get("/requests/{request_id}")
    async def get_request(request_id: str):
        if request_id not in app.state.requests:
            raise HTTPException(404)
        return app.state.requests[request_id].as_dict()

    return app


def app_from_env() -> FastAPI:
    env, redis = os.environ.get, None
    if env("REDIS_URL"):
        from redis.asyncio import Redis
        redis = Redis.from_url(env("REDIS_URL"))
    return create_app(
        env("BACKENDS", "http://127.0.0.1:9001").split(","), redis=redis,
        policy=env("POLICY", "concurrency"), slots=int(env("SLOTS", "4")),
        tenant_budget=int(env("TENANT_BUDGET", "100000")), path=env("BACKEND_PATH", "/generate"))
