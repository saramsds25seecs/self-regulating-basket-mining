"""Maintain HTK supports on the driver from Spark-prepared receipt buckets."""

from itertools import chain
from time import perf_counter

from pipeline.htk_search import rank_baskets
from pipeline.refresh import BatchResult, tracked_top


def item_masks(baskets):
    masks = {}
    for slot, basket in enumerate(baskets):
        bit = 1 << slot
        for item in basket:
            masks[item] = masks.get(item, 0) | bit
    return masks


def matches(pattern, masks):
    bits = masks.get(pattern[0], 0)
    for item in pattern[1:]:
        if not bits:
            break
        bits &= masks.get(item, 0)
    return bits.bit_count()


class LocalWindow:
    def __init__(self, certificate="receipts", mode="TS"):
        if certificate not in ("receipts", "singletons"):
            raise ValueError("Unknown outsider certificate")
        self.certificate = certificate
        self.mode = mode
        self.singleton_counts = {}
        self.singleton_max = 0
        self.buckets = {}
        self.last_batch = None
        self.totals = {}
        self.admitted = 0
        self.outsider_bound = 0
        self.capacity = None
        self.published = {}

    def update(self, batch_id, incoming, expired, k, capacity, sizing=None):
        """Incoming maps chronological bucket IDs to complete Spark-cleaned baskets."""
        if self.last_batch is not None and batch_id <= self.last_batch:
            return BatchResult(self, "retry")
        start = perf_counter()
        if any(i in self.buckets or i > batch_id for i in incoming):
            raise ValueError("Expected fresh bucket IDs")
        departed = [self.buckets[i] for i in set(expired) if i in self.buckets]
        admitted = sum(map(len, incoming.values()))
        totals = {}
        if self.last_batch is not None:
            plus = item_masks(chain.from_iterable(incoming.values()))
            minus = item_masks(chain.from_iterable(departed))
            totals = {p: n + matches(p, plus) - matches(p, minus) for p, n in self.totals.items()}
        active = self.buckets.copy()
        for i in expired:
            active.pop(i, None)
        active.update(incoming)
        a = self.admitted + admitted
        published, theta = tracked_top(totals, k)
        cert_start = perf_counter()
        growth = a
        if self.certificate == "singletons" and self.last_batch is not None:
            changed = {item: self.singleton_counts.get(item, 0) + mask.bit_count()
                       for item, mask in plus.items()}
            growth = max(self.singleton_max, max(changed.values(), default=0))
        margin = theta - self.outsider_bound - growth if theta is not None else None
        skip = margin is not None and margin > 0
        if skip and self.certificate == "singletons":
            self.singleton_counts.update(changed)
            self.singleton_max = growth
        certificate_seconds = perf_counter() - cert_start
        tracking = perf_counter() - start
        if skip:
            self.totals, self.published, self.admitted = totals, published, a
            outcome = BatchResult(self, "skip", tracking)
        else:
            start = perf_counter()
            resize = sizing.choose(self.capacity) if sizing else None
            size = resize["new_capacity"] if resize else capacity
            ranking = rank_baskets(list(chain.from_iterable(active.values())), k, size, self.mode)
            mining = perf_counter() - start
            start = perf_counter()
            self.totals, self.published = ranking.tracked, ranking.published
            self.outsider_bound, self.capacity, self.admitted = ranking.outsider_bound, size, 0
            self.singleton_counts.clear()
            self.singleton_max = 0
            outcome = BatchResult(self, "refresh", tracking, mining, perf_counter()-start,
                                  ranking.fits, resize)
        self.buckets, self.last_batch = active, batch_id
        outcome.certificate_seconds = certificate_seconds
        outcome.margin = margin
        return outcome
