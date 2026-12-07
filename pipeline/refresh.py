"""Publish current top-k using a certified bound or a complete search."""

from dataclasses import dataclass
from time import perf_counter

from pipeline.counts import Counts
from pipeline.mining import full_search


@dataclass
class RefreshState:
    counts: Counts
    outsider_bound: int
    admitted: int
    capacity: int
    published: dict


@dataclass
class BatchResult:
    state: RefreshState
    decision: str
    tracking_seconds: float = 0.0
    mining_seconds: float = 0.0
    rebuild_seconds: float = 0.0
    fits: int = 0
    resize: dict | None = None
    transfer_seconds: float = 0.0
    certificate_seconds: float = 0.0
    margin: int | None = None


def tracked_top(counts, k):
    positive = {pattern: support for pattern, support in counts.items() if support > 0}
    if len(positive) < k:
        return positive, None
    cutoff = sorted(positive.values(), reverse=True)[k - 1]
    return {pattern: support for pattern, support in positive.items() if support >= cutoff}, cutoff


def process(batch_id, incoming, expired, snapshot, k, capacity, state=None, partitions=None,
            choose_capacity=None, *, engine=full_search):
    if state is not None and batch_id <= state.counts.last_batch:
        return BatchResult(state, "retry")

    tracking_seconds = 0.0
    if state is not None:
        start = perf_counter()
        counts, arrivals = state.counts.advance_with_arrivals(batch_id, incoming, expired)
        admitted = state.admitted + arrivals
        published, cutoff = tracked_top(counts.totals, k)
        tracking_seconds = perf_counter() - start
        if cutoff is not None and state.outsider_bound + admitted < cutoff:
            updated = RefreshState(counts, state.outsider_bound, admitted, state.capacity, published)
            return BatchResult(updated, "skip", tracking_seconds)

    start = perf_counter()
    resize = None
    if choose_capacity is not None:
        resize = choose_capacity(state.capacity if state is not None else None)
        capacity = resize["new_capacity"]
    active = snapshot().cache()
    try:
        ranking = engine(active, k, capacity, partitions)
        mining_seconds = perf_counter() - start
        start = perf_counter()
        counts = Counts.rebuild(batch_id, active, ranking.tracked)
        if counts.totals != ranking.tracked:
            raise ValueError("Rebuilt support does not match full mining")
        rebuild_seconds = perf_counter() - start
    finally:
        active.unpersist()
    updated = RefreshState(counts, ranking.outsider_bound, 0, capacity, ranking.published)
    return BatchResult(updated, "refresh", tracking_seconds, mining_seconds, rebuild_seconds,
                       ranking.fits, resize, ranking.transfer_seconds)
