import random

import pytest

from app.strategies.optimistic import backoff_s


def test_backoff_doubles_up_to_the_cap(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(random, "uniform", lambda low, high: high)  # the longest possible pause
    longest_ms = [backoff_s(lost, base_ms=5) * 1000 for lost in range(1, 8)]
    assert longest_ms == pytest.approx([5, 10, 20, 40, 80, 100, 100])


def test_backoff_is_random() -> None:
    pauses = {backoff_s(5, base_ms=5) for _ in range(20)}
    assert len(pauses) > 1
    assert all(0 <= pause <= 0.08 for pause in pauses)
