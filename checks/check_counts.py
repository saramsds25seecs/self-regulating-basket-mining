"""Check arrivals, expiration and replay against direct counts."""

from pyspark.sql import SparkSession

from pipeline.counts import Counts
from pipeline.frames import local_rows


def check(spark):
    fields = {"batch_id": "BIGINT", "items": "ARRAY<STRING>"}
    first = [(0, ["A", "B"]), (0, ["A"]), (1, ["B"])]
    patterns = [("A",), ("B",), ("A", "B"), ("C",)]
    state = Counts.rebuild(1, local_rows(spark, first, fields), patterns)
    assert state.totals == dict(zip(patterns, [2, 2, 1, 0]))
    new = [(2, ["C", "B"]), (2, ["A", "C"])]
    incoming = local_rows(spark, new, fields).select("items")
    updated, admitted = state.advance_with_arrivals(2, incoming, [0])
    window = first[-1:] + new
    exact = {p: sum(set(p).issubset(items) for _, items in window) for p in patterns}
    assert updated.totals == exact
    assert admitted == len(new)
    assert updated.advance(2, incoming, [0]) is updated
    assert updated.advance_with_arrivals(2, incoming, [0]) == (updated, 0)
    assert updated.advance_with_arrivals(3, incoming.limit(0), [1])[1] == 0
    empty_buffer = Counts.rebuild(1, spark.range(0), [])
    assert empty_buffer.advance_with_arrivals(2, incoming, [])[1] == len(new)
    assert state.totals == dict(zip(patterns, [2, 2, 1, 0]))
    print("Exact counts match after expiration, arrival and batch replay", flush=True)


if __name__ == "__main__":
    spark = SparkSession.builder.appName("Check retail support updates").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    try:
        check(spark)
    finally:
        spark.stop()
