"""Compare full HTK-Miner with the two certified refresh policies."""

import argparse
import json
from pathlib import Path
from statistics import mean
from time import perf_counter

from pyspark.sql import SparkSession, Window, functions as F

from pipeline.adaptive import BufferCosts
from experiments.benchmark import SOURCES
from pipeline.frames import read_prepared
from pipeline.htk_search import htk_search, htk_topk
from pipeline.mining import full_search
from pipeline.refresh import process


BATCH_SIZE = 16
CALIBRATION_UPDATES = 3
TEST_UPDATES = 6
POLICIES = ("every_batch", "certified_fixed", "certified_adaptive")


def prepare(spark, source, window_size, updates, tail, *, after_date=None):
    """Assign chronological receipt buckets without transferring baskets to Python."""
    input_frame = read_prepared(spark, source)
    if after_date is not None:
        input_frame = input_frame.filter(F.col("batch_date") > F.lit(after_date).cast("date"))
    keys = ("batch_date", "timestamp", "receipt")
    order = [F.desc(key) for key in keys] if tail else list(keys)
    count = window_size + updates * BATCH_SIZE
    selected = input_frame.orderBy(*order).limit(count)
    indexed = (selected.withColumn("row", F.row_number().over(Window.orderBy(*keys)) - 1)
               .withColumn("batch_id", F.floor(F.col("row") / BATCH_SIZE))
               .select("receipt", "batch_date", "items", "batch_id").persist())
    if indexed.count() != count:
        indexed.unpersist()
        raise ValueError(f"{source}: not enough receipts for this pilot")
    boundaries = (indexed.agg(F.min("batch_date").alias("first_date"),
                              F.max("batch_date").alias("last_date")).first())
    return indexed, dict(first_date=str(boundaries.first_date), last_date=str(boundaries.last_date),
                         receipts=count)


def sequence(baskets, window_size, updates, k, policy, capacity, reference, sizing=None):
    state, records = None, []
    for step in range(updates + 1):
        start = perf_counter()
        end = window_size // BATCH_SIZE - 1 + step
        low = end - (window_size // BATCH_SIZE - 1)

        def snapshot():
            return baskets.filter(F.col("batch_id").between(low, end)).select("batch_id", "items")

        tracking = rebuild = 0.0
        resize = None
        if policy == "every_batch":
            ranking, transfer = htk_topk(snapshot(), k)
            mining = perf_counter() - start
            decision, searches = "refresh", 1
            tracked = 0
        else:
            previous = state.capacity if state else None
            incoming = baskets.filter(F.col("batch_id") == end).select("items")
            result = process(end, incoming, [low - 1], snapshot, k, capacity, state,
                             choose_capacity=sizing.choose if sizing is not None else None,
                             engine=htk_search)
            if sizing is not None:
                sizing.observe(previous, result)
            state = result.state
            ranking, decision, searches = state.published, result.decision, result.fits
            tracking, rebuild, mining = result.tracking_seconds, result.rebuild_seconds, result.mining_seconds
            transfer, resize = result.transfer_seconds, result.resize
            tracked = len(state.counts.totals)
        elapsed = perf_counter() - start
        if policy == "every_batch":
            reference.append(ranking)
        exact = ranking == reference[step]
        if not exact:
            raise AssertionError(f"{policy} k={k} window={window_size} step={step} differs from full HTK")
        records.append(dict(step=step, policy=policy, k=k, window_receipts=window_size,
                            incoming=window_size if step == 0 else BATCH_SIZE,
                            seconds=elapsed, transfer_seconds=transfer, tracking_seconds=tracking,
                            rebuild_seconds=rebuild, mining_seconds=mining, decision=decision,
                            searches=searches, exact=exact, patterns=len(ranking), tracked=tracked,
                            capacity=state.capacity if state else None, resize=resize))
    return records


def benchmark(spark, source, window_size, k):
    fixed = 2 * k
    early, calibration_range = prepare(spark, source, window_size, CALIBRATION_UPDATES, tail=False)
    later, held_out_range = prepare(spark, source, window_size, TEST_UPDATES, tail=True)
    try:
        if calibration_range["last_date"] >= held_out_range["first_date"]:
            raise ValueError("Calibration and test dates overlap")
        calibration_reference = []
        sequence(early, window_size, CALIBRATION_UPDATES, k, "every_batch", None, calibration_reference)
        calibration = {size: sequence(early, window_size, CALIBRATION_UPDATES, k, "calibration",
                                      size, calibration_reference)
                       for size in (fixed, 4 * k)}
        sizing = BufferCosts({size: rows[1:] for size, rows in calibration.items()})
        reference, batches = [], []
        for policy in POLICIES:
            batches.extend(sequence(later, window_size, TEST_UPDATES, k, policy, fixed, reference,
                                    sizing if policy == "certified_adaptive" else None))
        checked = []
        for step in (0, TEST_UPDATES):
            lo = step
            hi = step + window_size // BATCH_SIZE - 1
            active = later.filter(F.col("batch_id").between(lo, hi)).select("items").cache()
            try:
                expected = full_search(active, k, k, partitions=2).published
            finally:
                active.unpersist()
            if expected != reference[step]:
                raise AssertionError(f"{source} k={k} window={window_size} step={step}: Spark disagrees with HTK")
            checked.append(step)
        return dict(source=source, window_receipts=window_size, k=k,
                    calibration_range=calibration_range, held_out_range=held_out_range,
                    calibration=calibration, fp_growth_checked_steps=checked, batches=batches,
                    summary={p: summarize([r for r in batches if r["policy"] == p]) for p in POLICIES})
    finally:
        early.unpersist()
        later.unpersist()


def summarize(rows):
    return dict(batches=len(rows), exact=sum(r["exact"] for r in rows),
                full_searches=sum(r["searches"] for r in rows),
                skipped=sum(r["decision"] == "skip" for r in rows),
                total_seconds=sum(r["seconds"] for r in rows),
                mean_batch_seconds=mean(r["seconds"] for r in rows),
                max_batch_seconds=max(r["seconds"] for r in rows),
                transfer_seconds=sum(r["transfer_seconds"] for r in rows),
                local_search_seconds=sum(max(0.0, r["mining_seconds"] - r["transfer_seconds"]) for r in rows),
                tracking_seconds=sum(r["tracking_seconds"] for r in rows),
                rebuild_seconds=sum(r["rebuild_seconds"] for r in rows),
                peak_tracked=max(r["tracked"] for r in rows))


def run(spark, output, startup):
    settings = dict(sources=SOURCES, k=[10, 25], windows=[1024, 4096], batch_receipts=BATCH_SIZE,
                    calibration_updates=CALIBRATION_UPDATES, held_out_updates=TEST_UPDATES,
                    fixed_buffer="2*k", adaptive_candidates="2*k, 4*k",
                    calibration="earliest receipts, timed per capacity; no held-out dates used",
                    held_out="latest receipts, identical rolling windows per policy, all kth ties",
                    backend="existing Python HTK-Miner, TS mode",
                    timing="includes policy work, buffer maintenance and Spark-to-Python transfers; "
                           "session startup, shared input staging and FP-Growth audits excluded",
                    spark_startup_seconds=startup, master=spark.sparkContext.master, spark=spark.version,
                    repeats=1, scale_metric="window-size sensitivity on one local Spark host")
    results = []
    output.parent.mkdir(parents=True, exist_ok=True)
    for source in SOURCES:
        for window_size in settings["windows"]:
            for k in settings["k"]:
                result = benchmark(spark, source, window_size, k)
                results.append(result)
                temporary = output.with_suffix(".tmp")
                temporary.write_text(json.dumps(dict(settings=settings, runs=results), indent=2) + "\n",
                                     encoding="utf-8", newline="\n")
                temporary.replace(output)
                summary = ", ".join(f"{p} {m['full_searches']}/{m['batches']} searches "
                                    f"in {m['total_seconds']:.2f} s" for p, m in result["summary"].items())
                print(f"{source} k={k} window={window_size}: {summary}", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=Path("evaluation/htk_refresh_pilot.json"))
    args = parser.parse_args()
    start = perf_counter()
    spark = SparkSession.builder.appName("HTK-Miner refresh pilot").getOrCreate()
    startup = perf_counter() - start
    spark.sparkContext.setLogLevel("ERROR")
    try:
        run(spark, args.output, startup)
    finally:
        spark.stop()
