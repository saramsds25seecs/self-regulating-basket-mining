"""Compare high-k policies on chronological evaluation slices before the original pilot tail."""
import json
from pathlib import Path
from random import Random
from time import perf_counter
from pyspark.sql import SparkSession
from pipeline.adaptive import BufferCosts
from experiments.benchmark_htk import SOURCES
from experiments.benchmark_local_htk import deliver, replay
from pipeline.calibrated_capacity import CalibratedCapacity

POLICIES = ("scratch", "fixed_receipts", "fixed_singletons", "legacy_receipts",
            "legacy_singletons", "proposed_singletons")


def benchmark(spark, source, old_tail):
    k, window = 1000, 8192
    start = perf_counter()
    early_dates, early = deliver(spark, source, window, 3, False)
    exploration_input = perf_counter()-start
    dates, batches = deliver(spark, source, window, 6, False, after_date=early_dates["last_date"])
    assert early_dates["last_date"] < dates["first_date"] <= dates["last_date"] < old_tail
    early_ref, test_ref = [], []
    replay(early, window, k, "every_batch", None, early_ref)
    replay(batches, window, k, "every_batch", None, test_ref)
    profiles = {}
    for cert, sizes in (("receipts",(2000,4000)),("singletons",(1000,1100,1250,1500,2000,4000))):
        profiles[cert] = {size:replay(early, window, k, "calibration", size, early_ref, certificate=cert)
                          for size in sizes}
    trials = []
    rng = Random(223)
    for trial in range(3):
        order = list(POLICIES)
        rng.shuffle(order)
        for policy in order:
            sizing = None
            cert = policy.split("_")[-1]
            if policy.startswith("legacy"):
                sizing = BufferCosts({s:profiles[cert][s][1:] for s in (2000,4000)})
            if policy.startswith("proposed"):
                sizing = CalibratedCapacity(profiles[cert])
            if policy == "scratch":
                scratch_ref = []
                rows = replay(batches, window, k, "every_batch", None, scratch_ref)
                assert scratch_ref == test_ref
            else:
                rows = replay(batches, window, k, policy, 2000, test_ref, sizing, certificate=cert)
            trials.append(dict(trial=trial, policy=policy, batches=rows))
    return dict(source=source, k=k, window=window, calibration_dates=early_dates,
                evaluation_dates=dates, previous_tail_start=old_tail,
                exploration_input_seconds=exploration_input, calibration=profiles, trials=trials)


if __name__ == "__main__":
    spark = SparkSession.builder.appName("Adaptive HTK capacity pilot").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    path = Path("evaluation/adaptive_capacity.json")
    prior = json.loads(Path("evaluation/local_htk_pilot.json").read_text())
    try:
        results = []
        for source in SOURCES:
            tail = next(c["held_out_dates"]["first_date"] for c in prior
                        if c["source"]==source and c["k"]==1000)
            results.append(benchmark(spark, source, tail))
            temp = path.with_suffix(".tmp")
            temp.write_text(json.dumps(results, indent=2)+"\n", newline="\n")
            temp.replace(path)
            print(source, "finished", flush=True)
    finally:
        spark.stop()
