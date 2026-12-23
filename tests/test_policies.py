import asyncio

import pytest
from fakeredis import FakeAsyncRedis

from gateway.policies import Budget, Rejected, Scheduler


@pytest.mark.parametrize("cancel", [False, True])
def test_queue_is_bounded_and_never_leaks(cancel):
    async def go():
        s = Scheduler("concurrency", slots=1, max_queue=1)
        first = await s.acquire(10, 10, 5)
        second = asyncio.create_task(s.acquire(10, 10, 5))
        await asyncio.sleep(0)
        with pytest.raises(Rejected):
            await s.acquire(10, 10, 5)
        if cancel:
            second.cancel()
            await asyncio.gather(second, return_exceptions=True)
        s.release(first)
        if not cancel:
            s.release(await second)
        assert not s.running and not s.queue
    asyncio.run(go())


def test_unreachable_deadline_is_rejected():
    with pytest.raises(Rejected):
        asyncio.run(Scheduler("deadline", token_time=0.1).acquire(100, 100, 1))


@pytest.mark.parametrize("use_redis", [False, True])
def test_concurrent_reserves_never_overspend(use_redis):
    async def go():
        budget = Budget(100, FakeAsyncRedis() if use_redis else None)
        keys = await asyncio.gather(*(budget.reserve("t", 10) for _ in range(30)))
        assert 0 < sum(k is not None for k in keys) <= 10
    asyncio.run(go())
