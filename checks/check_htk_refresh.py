"""Check HTK's initial buffer and all subsequent certified answers."""

from collections import Counter
from itertools import combinations
from random import Random

from pyspark.sql import SparkSession

from pipeline.adaptive import BufferCosts
from pipeline.frames import local_rows
from pipeline.htk_search import htk_search, rank_baskets
from pipeline.mining import full_search
from pipeline.refresh import process


def exhaustive(baskets):
    return Counter(pattern for basket in baskets for size in range(1, len(basket) + 1)
                   for pattern in combinations(sorted(basket), size))


def expects(baskets, k, capacity):
    exact = exhaustive(baskets)
    leaders = sorted(exact.items(), key=lambda item: (-item[1], item[0]))
    cutoff = leaders[k - 1][1] if len(leaders) >= k else 1
    result = rank_baskets(baskets, k, capacity)
    assert result.published == {p: support for p, support in leaders if support >= cutoff}
    assert result.tracked == dict(leaders[:capacity])
    assert all(support <= result.outsider_bound for p, support in leaders[capacity:])
    assert result.outsider_bound == (leaders[capacity][1] if len(leaders) > capacity else 0)
    return result


def check_bounds():
    tied = expects([("A",), ("B",), ("C",)], 1, 2)
    assert len(tied.published) == 3 and len(tied.tracked) == 2 and tied.outsider_bound == 1
    short = expects([("A",), ("A",)], 4, 5)
    assert short.outsider_bound == 0
    short_sparse = expects([(str(i),) for i in range(64)], 10, 100)
    assert len(short_sparse.tracked) == 64 and short_sparse.outsider_bound == 0
    expects([], 3, 6)
    rng = Random(42)
    items = "ABCDEF"
    for _ in range(120):
        baskets = [tuple(sorted(rng.sample(items, rng.randint(1, 4)))) for _ in range(rng.randint(1, 20))]
        k = rng.randint(1, 12)
        expects(baskets, k, k + rng.randrange(8))
    print("HTK ranking and outsider bound match exhaustive counts on 124 cases", flush=True)


def check_replay(spark, adaptive):
    fields = {"batch_id": "BIGINT", "items": "ARRAY<STRING>"}
    window = list(enumerate("AAAAABBBCC"))
    state = None
    profile = lambda n: [dict(tracking_seconds=n, mining_seconds=0, rebuild_seconds=0)]
    sizing = BufferCosts({3: profile(0), 4: profile(0.001)})
    decisions = []
    for step, new in enumerate([None, "C", "D", "D", "D"]):
        batch_id = 9 + step
        expired = [] if new is None else [[0, 5, 1, 2][step - 1]]
        if new is not None:
            window = [row for row in window if row[0] not in expired] + [(batch_id, new)]
        active = local_rows(spark, [(i, [item]) for i, item in window], fields)
        incoming = local_rows(spark, [(batch_id, [new])] if new else [], fields)
        previous = state.capacity if state else None
        outcome = process(batch_id, incoming, expired, lambda: active, 2, 3, state, 2,
                          sizing.choose if adaptive else None, engine=htk_search)
        state = outcome.state
        exact = full_search(active, 2, 2, 2).published
        assert state.published == exact
        if step == 1:
            assert len(exact) == 3
        if adaptive and step == 2:
            outcome.tracking_seconds = 1.0  # Force a resize independently of machine timings.
            sizing.observe(previous, outcome)
        decisions.append(outcome.decision)
    assert decisions == ["refresh", "skip", "skip", "refresh", "skip" if adaptive else "refresh"]
    assert state.capacity == (4 if adaptive else 3)
    print(f"{'Adaptive' if adaptive else 'Fixed'} HTK replay: five Spark reference checks passed", flush=True)


if __name__ == "__main__":
    check_bounds()
    spark = SparkSession.builder.appName("Check HTK certified refresh").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    try:
        check_replay(spark, False)
        check_replay(spark, True)
    finally:
        spark.stop()
