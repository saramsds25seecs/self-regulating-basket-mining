"""Calibrate buffer costs and compare four policies on the saved held-out sequences."""

import argparse
import json
from pathlib import Path

from pyspark.sql import SparkSession

from pipeline.adaptive import BufferCosts
from experiments.benchmark import (BATCH_SIZE, CAPACITY, K, PARTITIONS, PERIOD, SOURCES, UPDATES,
                       WINDOW_BATCHES, benchmark, sequence, summarize)


def run(spark, baseline, output):
    original = json.loads(baseline.read_text(encoding="utf-8"))
    settings = original["settings"]
    expected = dict(k=K, fixed_capacity=CAPACITY, batch_size=BATCH_SIZE, window_batches=WINDOW_BATCHES,
                    updates=UPDATES, period=PERIOD, partitions=PARTITIONS,
                    master=spark.sparkContext.master, spark=spark.version)
    if any(settings[key] != value for key, value in expected.items()):
        raise ValueError("The fixed and adaptive comparisons must use the same settings")

    capacities = {f"certified_{size}": size for size in (CAPACITY // 2, CAPACITY, 2 * CAPACITY)}
    calibration, held_out = [], []
    for source in SOURCES:
        early = sequence(spark, source, "calibration")
        measurements = benchmark(spark, source, "calibration", early,
                                 ("every_batch", *capacities), capacities)
        calibration.extend(measurements)
        profiles = {size: [row for row in measurements if row["policy"] == name and row["step"] > 0]
                    for name, size in capacities.items()}
        later = sequence(spark, source, "held_out")
        policies = ("every_batch", "periodic", "certified_fixed", "certified_adaptive")
        records = benchmark(spark, source, "held_out", later, policies, sizing=BufferCosts(profiles))
        keys = ("step", "date", "first_receipt", "last_receipt", "incoming")
        previous = [r for r in original["batches"]
                    if r["source"] == source and r["split"] == "held_out" and r["policy"] == "every_batch"]
        current = [r for r in records if r["policy"] == "every_batch"]
        if [[r[key] for key in keys] for r in previous] != [[r[key] for key in keys] for r in current]:
            raise ValueError(f"{source} held-out batch boundaries changed")
        held_out.extend(records)

    settings = dict(settings, candidate_capacities=list(capacities.values()),
                    adaptive_score="mean tracking plus amortized mining and rebuild time; "
                                   "calibration updates and up to 12 previous updates at the same size")
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(dict(settings=settings, calibration=calibration, batches=held_out,
                                     summary=summarize(held_out)), indent=2) + "\n",
                      encoding="utf-8", newline="\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline", type=Path, default=Path("evaluation/fixed.json"))
    parser.add_argument("--output", type=Path, default=Path("evaluation/adaptive.json"))
    args = parser.parse_args()
    spark = SparkSession.builder.appName("Compare retail buffer sizes").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    try:
        run(spark, args.baseline, args.output)
    finally:
        spark.stop()
