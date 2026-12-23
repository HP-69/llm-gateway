"""Stands in for a model server, with controllable delay and failures."""
import asyncio
import os

from fastapi import FastAPI
from fastapi.responses import JSONResponse, StreamingResponse


def output_length(body):
    p = str(body.get("prompt", ""))
    return min(body["max_tokens"], int(p[4:])) if p.startswith("len=") else body["max_tokens"]


def create_backend(delay: float = 0.02, fail: str | None = None, slots: int = 1000) -> FastAPI:
    """fail: None, "error" (HTTP 500) or "truncate" (stream stops early)."""
    app = FastAPI()
    app.state.active = 0  # generations currently running
    gate = asyncio.Semaphore(slots)  # capacity, like a real server

    @app.post("/generate")
    async def generate(body: dict):
        if fail == "error":
            return JSONResponse({"error": "boom"}, status_code=500)

        async def tokens():
            await gate.acquire()
            app.state.active += 1
            try:
                for i in range(output_length(body)):
                    await asyncio.sleep(delay)
                    if fail == "truncate" and i == 2:
                        return
                    yield f"data: tok{i}\n\n"
                yield "data: [DONE]\n\n"
            finally:
                app.state.active -= 1
                gate.release()

        return StreamingResponse(tokens(), media_type="text/event-stream")

    return app


def app_from_env() -> FastAPI:
    return create_backend(float(os.getenv("DELAY", "0.05")), os.getenv("FAIL") or None)
