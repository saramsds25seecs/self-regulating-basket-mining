"""Exact support rankings from a Spark FP-Growth snapshot."""

from dataclasses import dataclass

from pyspark.ml.fpm import FPGrowth
from pyspark.sql import functions as F


@dataclass
class Ranking:
    published: dict[tuple[str, ...], int]
    tracked: dict[tuple[str, ...], int]
    outsider_bound: int
    fits: int
    transfer_seconds: float = 0.0


def full_search(baskets, k, capacity, partitions=None):
    """Return all kth-place ties and a bound for the untracked itemsets."""
    if not 1 <= k <= capacity:
        raise ValueError("Expected 1 <= k <= capacity")
    size = baskets.count()
    if size == 0:
        return Ranking({}, {}, 0, 0)

    minimum = max(1, (size + 9) // 10)
    fits = 0
    while True:
        # Spark uses ceil(minSupport * size). Use the midpoint of the
        # interval for this count to leave room for floating-point rounding.
        miner = FPGrowth(itemsCol="items", minSupport=(minimum - 0.5) / size)
        if partitions is not None:
            miner.setNumPartitions(partitions)
        ranked = (miner.fit(baskets).freqItemsets
                  .select(F.sort_array("items").alias("items"), "freq"))
        fits += 1
        leaders = ranked.orderBy(F.desc("freq"), "items").take(capacity + 1)
        if len(leaders) >= capacity or minimum == 1:
            break
        minimum = max(1, minimum // 2)

    tracked = {tuple(row.items): row.freq for row in leaders[:capacity]}
    bound = max(minimum - 1, leaders[capacity].freq if len(leaders) > capacity else 0)
    if len(leaders) < k:
        published = tracked.copy()
    else:
        cutoff = leaders[k - 1].freq
        published = {tuple(row.items): row.freq for row in leaders if row.freq >= cutoff}
        if leaders[-1].freq == cutoff and len(leaders) == capacity + 1:
            # The bounded fetch may have cut through the kth-place tie.
            published = {tuple(row.items): row.freq
                         for row in ranked.filter(F.col("freq") >= cutoff).collect()}
    return Ranking(published, tracked, bound, fits)
