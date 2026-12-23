"""End-to-end tests over real sockets, so disconnects behave as they do in production."""
import socket
import threading
import time
from contextlib import contextmanager

import httpx
import uvicorn

from fake_backend.app import create_backend
from gateway.app import create_app
from gateway.testing import serve


def post(url, max_tokens=5):
    return httpx.post(f"{url}/v1/completions", json={"prompt": "hi", "max_tokens": max_tokens})


def record(url, response):
    return httpx.get(f"{url}/requests/{response.headers['x-request-id']}").json()


def wait_for(check, timeout=3.0):
    end = time.time() + timeout
    while time.time() < end:
        if check():
            return True
        time.sleep(0.02)
    return False


def test_completes():
    with serve(create_backend()) as b, serve(create_app([b])) as g:
        r = post(g)
        assert r.text.endswith("data: [DONE]\n\n")
        rec = record(g, r)
        assert (rec["state"], rec["tokens"]) == ("completed", 5)


def test_rejects_oversized():
    with serve(create_app(["http://127.0.0.1:1"], max_tokens_limit=10)) as g:
        r = post(g, 11)
        assert r.status_code == 429
        assert record(g, r)["state"] == "rejected"


def test_retries_on_next_backend():
    with serve(create_backend(fail="error")) as bad, serve(create_backend()) as good, \
            serve(create_app([bad, good])) as g:
        rec = record(g, post(g))
        assert (rec["state"], rec["attempts"]) == ("completed", 2)


def test_all_backends_down():
    with serve(create_app(["http://127.0.0.1:1"])) as g:
        r = post(g)
        assert r.status_code == 502
        assert record(g, r)["state"] == "failed"


def test_truncated_stream_fails_without_retry():
    with serve(create_backend(fail="truncate")) as b, serve(create_app([b, b])) as g:
        rec = record(g, post(g))
        assert (rec["state"], rec["reason"], rec["attempts"]) == ("failed", "truncated_stream", 1)


def test_disconnect_cancels_generation():
    backend = create_backend(delay=0.05)
    with serve(backend) as b, serve(create_app([b])) as g:
        body = {"prompt": "hi", "max_tokens": 200}
        with httpx.stream("POST", f"{g}/v1/completions", json=body) as r:
            next(r.iter_lines())
        assert wait_for(lambda: record(g, r)["state"] == "cancelled")
        assert wait_for(lambda: backend.state.active == 0)


def test_tenant_budget_is_enforced():
    with serve(create_backend()) as b, serve(create_app([b], tenant_budget=8)) as g:
        assert post(g, 5).status_code == 200
        assert post(g, 5).status_code == 429
