"""Track exact support by active batch, so expiration needs no basket scan."""

from collections import Counter
from dataclasses import dataclass

from pyspark.sql import functions as F

from pipeline.frames import local_rows


def count_matches(baskets, patterns):
    """Return a sparse count map per batch from a DataFrame with batch_id and items."""
    patterns = list(patterns)
    if not patterns:
        return {}
    candidates = local_rows(baskets.sparkSession, [(pattern,) for pattern in patterns],
                            {"pattern": "ARRAY<STRING>"})
    matches = baskets.join(
        F.broadcast(candidates),
        F.size(F.array_except("pattern", "items")) == 0,
    ).groupBy("batch_id", "pattern").count()
    by_batch = {}
    for row in matches.collect():
        by_batch.setdefault(row.batch_id, {})[tuple(row.pattern)] = row["count"]
    return by_batch


@dataclass
class Counts:
    last_batch: int
    totals: dict
    buckets: dict

    @classmethod
    def rebuild(cls, last_batch, snapshot, tracked):
        buckets = count_matches(snapshot, tracked)
        totals = Counter(dict.fromkeys(tracked, 0))
        for counts in buckets.values():
            totals.update(counts)
        return cls(last_batch, dict(totals), buckets)

    def advance(self, batch_id, incoming, expired):
        updated, _ = self.advance_with_arrivals(batch_id, incoming, expired)
        return updated

    def advance_with_arrivals(self, batch_id, incoming, expired):
        """Count new baskets and candidate matches in the same Spark action."""
        # The replay assigns increasing IDs. Previously processed IDs are retries.
        if batch_id <= self.last_batch:
            return self, 0
        buckets = self.buckets.copy()
        totals = Counter(self.totals)
        for old_batch in expired:
            totals.subtract(buckets.pop(old_batch, {}))
        # The empty itemset matches every basket. Remove it before storing pattern state.
        new = count_matches(incoming.withColumn("batch_id", F.lit(batch_id)), [(), *totals])
        buckets[batch_id] = new.get(batch_id, {})
        admitted = buckets[batch_id].pop((), 0)
        totals.update(buckets[batch_id])
        return Counts(batch_id, dict(totals), buckets), admitted
