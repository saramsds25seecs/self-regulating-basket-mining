"""Compare Spark to exhaustive counts and the existing HTK-Miner notebook."""

from collections import Counter
from itertools import combinations
from pathlib import Path
import sys

from pyspark.sql import SparkSession, functions as F

from frames import local_rows, read_prepared
from mining import full_search

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from miners.htk import htk_miner


def check(spark):
    data = [["A", "B"], ["A", "C"], ["B", "C"], ["D"], ["E"]]
    fields = {"items": "ARRAY<STRING>"}
    toy = local_rows(spark, [(items,) for items in data], fields)
    truth = Counter(pattern for items in data for length in range(1, len(items) + 1)
                    for pattern in combinations(items, length))
    for k, capacity in [(1, 1), (4, 5), (12, 14)]:
        result = full_search(toy, k, capacity, partitions=2)
        cutoff = sorted(truth.values(), reverse=True)[min(k, len(truth)) - 1]
        assert result.published == {p: n for p, n in truth.items() if n >= cutoff}
        assert all(n <= result.outsider_bound for p, n in truth.items() if p not in result.tracked)
    low_support = full_search(
        local_rows(spark, [([str(i)],) for i in range(30)], fields),
        2, 4, partitions=2)
    assert low_support.fits > 1 and len(low_support.published) == 30
    assert not full_search(toy.limit(0), 2, 4).published
    print("Brute-force checks passed, including ties and threshold retries", flush=True)

    for source in ("online_retail", "bakery", "square"):
        snapshot = (read_prepared(spark, source)
                    .orderBy("batch_date", "timestamp", "receipt").limit(200).select("items").cache())
        try:
            rows = [tuple(row.items) for row in snapshot.collect()]
            result = full_search(snapshot, 10, 20, partitions=2)
            expected, _ = htk_miner(rows, 10, mode="TS")
            assert result.published == expected, source
            for pattern, support in expected.items():
                if pattern in result.tracked:
                    assert result.tracked[pattern] == support
                else:
                    assert support <= result.outsider_bound
            print(f"{source}: itemsets and support counts match HTK-Miner on 200 receipts", flush=True)
        finally:
            snapshot.unpersist()


if __name__ == "__main__":
    spark = SparkSession.builder.appName("Check exact retail rankings").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    try:
        check(spark)
    finally:
        spark.stop()
