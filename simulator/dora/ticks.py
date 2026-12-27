"""Timing shared by the nodes."""

import time
from collections.abc import Iterator


def ticks(hz: float) -> Iterator[int]:
    """Count up at the given rate, without accumulating the delay of each tick."""
    start = time.monotonic()
    tick = 0
    while True:
        yield tick
        tick += 1
        time.sleep(max(0.0, start + tick / hz - time.monotonic()))
