import asyncio, heapq, itertools, time
from collections import deque


class Rejected(Exception):
    pass


class Scheduler:
    """fifo: admit all. concurrency: fixed slots. tokens: cap in-flight max_tokens.
    deadline: slots, earliest deadline first, reject work predicted to miss."""

    def __init__(self, policy="fifo", slots=4, max_queue=32, budget=450, token_time=0.011):
        assert policy in {"fifo", "concurrency", "tokens", "deadline"}
        self.policy, self.slots, self.max_queue = policy, slots, max_queue
        self.budget, self.token_time = budget, token_time
        self.running, self.queue, self.seq = {}, [], itertools.count()

    def _fits(self, cost):
        if self.policy == "fifo":
            return True
        if self.policy == "tokens":
            return not self.running or sum(self.running.values()) + cost <= self.budget
        return len(self.running) < self.slots

    async def acquire(self, max_tokens, predicted, deadline):
        cost = predicted if self.policy == "deadline" else max_tokens
        if self.policy == "deadline":
            busy = len(self.running) >= self.slots
            ahead = sum(self.running.values()) + sum(e[2] for e in self.queue)
            wait = ahead / self.slots if busy else 0
            if (wait + cost) * self.token_time > deadline:
                raise Rejected("deadline_unreachable")
        ticket = next(self.seq)
        if not self.queue and self._fits(cost):
            self.running[ticket] = cost
            return ticket
        if len(self.queue) >= self.max_queue:
            raise Rejected("queue_full")
        future = asyncio.get_running_loop().create_future()
        priority = time.monotonic() + deadline if self.policy == "deadline" else ticket
        entry = (priority, ticket, cost, future)
        heapq.heappush(self.queue, entry)
        try:
            await future
        except asyncio.CancelledError:
            if entry in self.queue:
                self.queue.remove(entry)
                heapq.heapify(self.queue)
                self._drain()
            else:
                self.release(ticket)
            raise
        return ticket

    def release(self, ticket):
        if self.running.pop(ticket, None) is not None:
            self._drain()

    def _drain(self):
        while self.queue and self._fits(self.queue[0][2]):
            _, ticket, cost, future = heapq.heappop(self.queue)
            if not future.done():
                self.running[ticket] = cost
                future.set_result(None)


class Predictor:
    """Rolling quantile of the share of max_tokens that completed requests used."""

    def __init__(self, q=0.8):
        self.q, self.ratios = q, deque(maxlen=200)

    def predict(self, max_tokens):
        if not self.ratios:
            return max_tokens
        ratio = sorted(self.ratios)[int(self.q * (len(self.ratios) - 1))]
        return max(1, round(max_tokens * ratio))

    def observe(self, tokens, max_tokens):
        self.ratios.append(tokens / max_tokens)


class Budget:
    """Per-tenant tokens per minute: reserve up front, refund what was not used."""

    def __init__(self, limit, redis=None):
        self.limit, self.redis, self.used = limit, redis, {}

    async def _add(self, key, n):
        if self.redis is None:
            self.used[key] = self.used.get(key, 0) + n
            return self.used[key]
        total = await self.redis.incrby(key, n)
        await self.redis.expire(key, 120)
        return total

    async def reserve(self, tenant, n):
        key = f"budget:{tenant}:{int(time.time() // 60)}"
        try:
            if await self._add(key, n) > self.limit:
                await self._add(key, -n)
                return None
        except Exception:
            raise Rejected("budget_store_unavailable")  # fail closed
        return key

    async def settle(self, key, unused):
        try:
            await self._add(key, -unused)
        except Exception:
            pass  # over-charges the tenant until the window ends, never under
