"""Check the certificate at each step against complete Spark mining."""

from pyspark.sql import SparkSession

from frames import local_rows
from mining import full_search
from refresh import process


def check(spark):
    window = list(enumerate("AAAAABBBCC"))
    state = None
    expected = ["refresh", "skip", "skip", "refresh", "refresh"]
    for step, new in enumerate([None, "C", "D", "D", "D"]):
        batch_id = 9 + step
        expired = []
        if new is not None:
            old = [0, 5, 1, 2][step - 1]
            expired = [old]
            window = [row for row in window if row[0] != old] + [(batch_id, new)]
        fields = {"batch_id": "BIGINT", "items": "ARRAY<STRING>"}
        active = local_rows(spark, [(i, [item]) for i, item in window], fields)
        incoming = local_rows(spark, [(batch_id, [new])] if new else [], fields)
        outcome = process(batch_id, incoming, expired, lambda: active, 2, 3, state, 2)
        state = outcome.state
        assert outcome.decision == expected[step]
        assert full_search(active, 2, 2, 2).published == state.published
        print(f"Batch {step}: {outcome.decision}, exact result {state.published}", flush=True)
    assert state.published == {("C",): 3, ("D",): 3}


if __name__ == "__main__":
    spark = SparkSession.builder.appName("Check fixed-buffer refresh").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    try:
        check(spark)
    finally:
        spark.stop()
