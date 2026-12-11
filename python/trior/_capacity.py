"""Borrower-aware capacity limits for tasks and worker threads."""
from dataclasses import dataclass
from math import inf

from ._runtime import (
    WouldBlock,
    _AcquireRelease,
    _ParkingLot,
    _SHIELDED_CHECKPOINT,
    _checkpoint_if_cancelled,
    _runtime,
    _yield,
)


def _task_key():
    runtime = _runtime.get(None)
    if runtime is None:
        raise RuntimeError("a running Trior task is required")
    return runtime, runtime.current_task_id()


@dataclass(frozen=True)
class CapacityLimiterStatistics:
    borrowed_tokens: int
    total_tokens: int | float
    borrowers: list
    tasks_waiting: int


class CapacityLimiter(_AcquireRelease):
    """Limit concurrent users of a resource to one token per borrower."""

    def __init__(self, total_tokens):
        self._holders = set()
        self._lot = _ParkingLot()
        self._requests = {}
        self.total_tokens = total_tokens

    @property
    def total_tokens(self):
        return self._total

    @total_tokens.setter
    def total_tokens(self, value):
        if not isinstance(value, int) and value != inf:
            raise TypeError("capacity must be an integer or infinity")
        if value < 0:
            raise ValueError("capacity must be nonnegative")
        self._total = value
        self._grant_waiters()

    @property
    def borrowed_tokens(self):
        return len(self._holders)

    @property
    def available_tokens(self):
        return self._total - self.borrowed_tokens

    def statistics(self):
        return CapacityLimiterStatistics(
            self.borrowed_tokens, self.total_tokens, list(self._holders), len(self._lot.queue)
        )

    def _grant_waiters(self):
        while self.available_tokens > 0 and len(self._lot.queue):
            task = self._lot.unpark()
            if task is not None:
                self._holders.add(self._requests[task])

    def acquire_on_behalf_of_nowait(self, borrower):
        if borrower in self._holders:
            raise RuntimeError("borrower already holds a token")
        if self.available_tokens <= 0 or len(self._lot.queue):
            raise WouldBlock
        self._holders.add(borrower)

    async def acquire_on_behalf_of(self, borrower):
        await _checkpoint_if_cancelled()
        try:
            self.acquire_on_behalf_of_nowait(borrower)
        except WouldBlock:
            task = _task_key()
            self._requests[task] = borrower
            try:
                await self._lot.park()
            finally:
                del self._requests[task]
        else:
            await _yield(_SHIELDED_CHECKPOINT)

    def release_on_behalf_of(self, borrower):
        if borrower not in self._holders:
            raise RuntimeError("borrower does not hold a token")
        self._holders.remove(borrower)
        self._grant_waiters()

    def acquire_nowait(self):
        self.acquire_on_behalf_of_nowait(_task_key())

    async def acquire(self):
        await self.acquire_on_behalf_of(_task_key())

    def release(self):
        self.release_on_behalf_of(_task_key())
