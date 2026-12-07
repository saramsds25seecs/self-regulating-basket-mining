"""Check the certificate at each step against complete Spark mining."""

from pyspark.sql import SparkSession

from pipeline.adaptive import BufferCosts
from pipeline.frames import local_rows
from pipeline.mining import full_search
from pipeline.refresh import process


def check(spark, adapt=False):
    window = list(enumerate("AAAAABBBCC"))
    state = None
    expected = ["refresh", "skip", "skip", "refresh", "refresh"]
    sizing = BufferCosts({
        3: [dict(tracking_seconds=0.0, mining_seconds=0.0, rebuild_seconds=0.0)],
        4: [dict(tracking_seconds=0.001, mining_seconds=0.0, rebuild_seconds=0.0)],
    })
    if adapt:
        expected[-1] = "skip"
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
        previous = state.capacity if state is not None else None
        outcome = process(batch_id, incoming, expired, lambda: active, 2, 3, state, 2,
                          sizing.choose if adapt else None)
        state = outcome.state
        assert outcome.decision == expected[step]
        assert full_search(active, 2, 2, 2).published == state.published
        if adapt:
            if outcome.decision == "skip":
                assert outcome.resize is None and state.capacity == previous
            if step == 3:
                assert outcome.resize["previous_capacity"] == 3
                assert state.capacity == outcome.resize["new_capacity"] == 4
            # A known positive cost makes the fixture's change independent of machine timing.
            if step == 2:
                outcome.tracking_seconds = 1.0
                sizing.observe(previous, outcome)
        print(f"Batch {step}: {outcome.decision}, exact result {state.published}", flush=True)
    assert state.published == {("C",): 3, ("D",): 3}


if __name__ == "__main__":
    spark = SparkSession.builder.appName("Check fixed-buffer refresh").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    try:
        check(spark)
        check(spark, adapt=True)
    finally:
        spark.stop()
