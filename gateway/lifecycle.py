"""Every request moves through these states and ends in exactly one terminal state."""
import time
import uuid
from enum import Enum


class State(str, Enum):
    RECEIVED = "received"
    DISPATCHED = "dispatched"
    STREAMING = "streaming"
    COMPLETED = "completed"
    REJECTED = "rejected"
    FAILED = "failed"
    CANCELLED = "cancelled"


TERMINAL = {State.COMPLETED, State.REJECTED, State.FAILED, State.CANCELLED}

ALLOWED = {
    State.RECEIVED: {State.DISPATCHED, State.REJECTED, State.FAILED, State.CANCELLED},
    State.DISPATCHED: {State.STREAMING, State.FAILED, State.CANCELLED},
    State.STREAMING: {State.COMPLETED, State.FAILED, State.CANCELLED},
}


class InvalidTransition(Exception):
    pass


class Request:
    def __init__(self, tenant: str):
        self.id = uuid.uuid4().hex
        self.tenant = tenant
        self.state = State.RECEIVED
        self.history = [(State.RECEIVED, time.monotonic())]
        self.tokens = 0
        self.attempts = 0
        self.reason = None

    @property
    def done(self) -> bool:
        return self.state in TERMINAL

    def move(self, new: State, reason: str | None = None) -> None:
        if new not in ALLOWED.get(self.state, set()):
            raise InvalidTransition(f"{self.state.value} -> {new.value}")
        self.state = new
        self.reason = reason or self.reason
        self.history.append((new, time.monotonic()))

    def as_dict(self) -> dict:
        start = self.history[0][1]
        return {
            "id": self.id, "tenant": self.tenant, "state": self.state.value,
            "tokens": self.tokens, "attempts": self.attempts, "reason": self.reason,
            "history": [[s.value, round(t - start, 4)] for s, t in self.history],
        }
