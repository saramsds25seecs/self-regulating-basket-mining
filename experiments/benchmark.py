"""Compare refresh policies on chronological windows from all retail sources."""

import argparse
import json
from pathlib import Path
from statistics import mean
from time import perf_counter

from pyspark.sql import SparkSession, functions as F

from pipeline.frames import local_rows, read_prepared
from pipeline.mining import full_search
from pipeline.refresh import process


SOURCES = ("online_retail", "bakery", "square")
K = 10
CAPACITY = 40
BATCH_SIZE = 16
WINDOW_BATCHES = 128
UPDATES = 6
PERIOD = 3
PARTITIONS = 2
FIELDS = {"batch_id": "BIGINT", "items": "ARRAY<STRING>"}


def sequence(spark, source, split):
    prepared = read_prepared(spark, source)
    total = (WINDOW_BATCHES + UPDATES) * BATCH_SIZE
    keys = ("batch_date", "timestamp", "receipt")
    order = [F.desc(key) for key in keys] if split == "held_out" else list(keys)
    rows = prepared.orderBy(*order).limit(total).select(*keys, "items").collect()
    if len(rows) != total:
        raise ValueError(f"{source} has too few receipts for {split}")
    if split == "held_out":
        rows.reverse()
    return [rows[i:i + BATCH_SIZE] for i in range(0, total, BATCH_SIZE)]


def benchmark(spark, source, split, batches, policies, capacities=None, sizing=None):
    capacities = capacities or {"certified_fixed": CAPACITY}
    records = []
    reference = {}
    for policy in policies:
        state, published = None, None
        for step in range(UPDATES + 1):
            start = perf_counter()
            batch_id = WINDOW_BATCHES - 1 + step
            end = batch_id + 1
            window_start = end - WINDOW_BATCHES

            def snapshot():
                return local_rows(spark,
                                  [(i, row.items) for i in range(window_start, end) for row in batches[i]],
                                  FIELDS)

            tracking = mining = rebuild = 0.0
            fits = 0
            resize = None
            if policy in capacities or (policy == "certified_adaptive" and sizing is not None):
                adaptive = policy == "certified_adaptive"
                previous = state.capacity if state is not None else None
                incoming = local_rows(spark, [(batch_id, row.items) for row in batches[batch_id]], FIELDS)
                outcome = process(batch_id, incoming, [window_start - 1], snapshot, K,
                                  capacities.get(policy, CAPACITY), state, PARTITIONS,
                                  sizing.choose if adaptive else None)
                if adaptive:
                    sizing.observe(previous, outcome)
                state, decision = outcome.state, outcome.decision
                published = state.published
                tracking = outcome.tracking_seconds
                mining = outcome.mining_seconds
                rebuild = outcome.rebuild_seconds
                fits = outcome.fits
                resize = outcome.resize
            elif policy == "every_batch" or step % PERIOD == 0:
                search_start = perf_counter()
                active = snapshot().cache()
                try:
                    ranking = full_search(active, K, K, PARTITIONS)
                finally:
                    active.unpersist()
                published, decision, fits = ranking.published, "refresh", ranking.fits
                mining = perf_counter() - search_start
            else:
                decision = "reuse"
            elapsed = perf_counter() - start
            if policy == "every_batch":
                reference[step] = published
            correct = published == reference[step]
            if policy.startswith("certified") and not correct:
                raise AssertionError(f"{source} {split} {policy} batch {step} disagrees with full search")
            records.append(dict(source=source, split=split, policy=policy, step=step,
                                date=str(batches[batch_id][-1].batch_date),
                                first_receipt=batches[batch_id][0].receipt,
                                last_receipt=batches[batch_id][-1].receipt,
                                incoming=BATCH_SIZE if step else WINDOW_BATCHES * BATCH_SIZE,
                                decision=decision, exact=correct, seconds=elapsed,
                                tracking_seconds=tracking, rebuild_seconds=rebuild,
                                mining_seconds=mining, fits=fits,
                                capacity=state.capacity if state else None,
                                outsider_bound=state.outsider_bound if state else None))
            if resize is not None:
                records[-1]["resize"] = resize
        print(f"{source} {split} {policy}: {sum(row['exact'] for row in records[-UPDATES-1:])}"
              f"/{UPDATES + 1} exact batches", flush=True)
    return records


def summarize(records):
    summary = []
    groups = sorted({(r["source"], r["split"], r["policy"]) for r in records})
    for source, split, policy in groups:
        group = [r for r in records if (r["source"], r["split"], r["policy"]) == (source, split, policy)]
        latencies = sorted(r["seconds"] for r in group)
        summary.append(dict(source=source, split=split, policy=policy, batches=len(group),
                            exact=sum(r["exact"] for r in group),
                            stale=sum(not r["exact"] for r in group),
                            full_searches=sum(r["decision"] == "refresh" for r in group),
                            fits=sum(r["fits"] for r in group), total_seconds=sum(latencies),
                            mean_batch_seconds=mean(latencies), max_batch_seconds=latencies[-1],
                            tracking_seconds=sum(r["tracking_seconds"] for r in group),
                            rebuild_seconds=sum(r["rebuild_seconds"] for r in group),
                            mining_seconds=sum(r["mining_seconds"] for r in group)))
    return summary


def run(spark, output):
    policies = ("every_batch", "periodic", "certified_fixed")
    records = []
    for source in SOURCES:
        for split in ("calibration", "held_out"):
            records.extend(benchmark(spark, source, split, sequence(spark, source, split), policies))
    settings = dict(k=K, fixed_capacity=CAPACITY, batch_size=BATCH_SIZE, window_batches=WINDOW_BATCHES,
                    updates=UPDATES, period=PERIOD, partitions=PARTITIONS,
                    master=spark.sparkContext.master, spark=spark.version,
                    sampling="earliest receipts for calibration, latest receipts for held-out replay",
                    timing="starts with ready batches, includes warm-up window mining and all policy work")
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(dict(settings=settings, batches=records, summary=summarize(records)),
                                 indent=2) + "\n", encoding="utf-8", newline="\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=Path("evaluation/fixed.json"))
    args = parser.parse_args()
    spark = SparkSession.builder.appName("Benchmark retail refresh policies").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    try:
        run(spark, args.output)
    finally:
        spark.stop()
