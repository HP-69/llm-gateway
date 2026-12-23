import pytest

from gateway.lifecycle import TERMINAL, InvalidTransition, Request, State


def test_happy_path():
    req = Request("a")
    for state in (State.DISPATCHED, State.STREAMING, State.COMPLETED):
        req.move(state)
    assert req.done


@pytest.mark.parametrize("end", list(TERMINAL))
def test_terminal_states_are_final(end):
    req = Request("a")
    req.state = end
    for new in State:
        with pytest.raises(InvalidTransition):
            req.move(new)
