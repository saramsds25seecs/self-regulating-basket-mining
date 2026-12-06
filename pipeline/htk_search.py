"""Use the notebook's HTK-Miner as a complete window refresh."""

from pathlib import Path
import sys
from time import perf_counter

from mining import Ranking

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from miners.htk import htk_miner


def rank_baskets(baskets, k, capacity):
    """Include all kth ties and retain at most capacity patterns for tracking."""
    if not 1 <= k <= capacity:
        raise ValueError("Expected 1 <= k <= capacity")
    if not baskets:
        return Ranking({}, {}, 0, 0)
    # The first excluded rank gives an exact bound, even when it ties rank L.
    patterns, _ = htk_miner(baskets, capacity + 1, mode="TS")
    # In the notebook implementation a short result can include zero-support combinations.
    ranked = sorted(((pattern, count) for pattern, count in patterns.items() if count > 0),
                    key=lambda item: (-item[1], item[0]))
    tracked = dict(ranked[:capacity])
    cutoff = ranked[k - 1][1] if len(ranked) >= k else 1
    published = {pattern: count for pattern, count in ranked if count >= cutoff}
    bound = ranked[capacity][1] if len(ranked) > capacity else 0
    return Ranking(published, tracked, bound, 1)


def htk_search(baskets, k, capacity, partitions=None):
    """Transfer only item arrays on a search. The local miner uses one Python process."""
    started = perf_counter()
    rows = [tuple(row.items) for row in baskets.select("items").collect()]
    transfer = perf_counter() - started
    ranking = rank_baskets(rows, k, capacity)
    ranking.transfer_seconds = transfer
    return ranking


def htk_topk(baskets, k):
    """Run the original HTK-Miner top-k search from scratch."""
    started = perf_counter()
    rows = [tuple(row.items) for row in baskets.select("items").collect()]
    transfer = perf_counter() - started
    raw, _ = htk_miner(rows, k, mode="TS") if rows else ({}, 0)
    return {pattern: count for pattern, count in raw.items() if count > 0}, transfer
