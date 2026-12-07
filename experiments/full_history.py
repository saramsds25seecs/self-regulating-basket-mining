"""Replay all prepared receipts in calendar-month batches."""

import argparse
import json
from pathlib import Path
from time import perf_counter

from pyspark.sql import SparkSession, functions as F

from pipeline.adaptive import BufferCosts
from experiments.benchmark import CAPACITY, K, PARTITIONS, PERIOD, SOURCES, summarize
from pipeline.frames import read_prepared
from pipeline.mining import full_search
from pipeline.preprocess import SOURCES as PREPARED_SOURCES
from pipeline.refresh import process


WINDOW_MONTHS = 3
POLICIES = ("every_batch", "periodic", "certified_fixed", "certified_adaptive")


def month_label(month):
    return f"{month // 12:04d}-{month % 12 + 1:02d}"


def replay(spark, source, pilot, save):
    receipts = (read_prepared(spark, source)
                .select("receipt", "items", "batch_date",
                        (F.year("batch_date") * 12 + F.month("batch_date") - 1).alias("batch_id"))
                .persist())
    try:
        monthly = receipts.groupBy("batch_id").count().orderBy("batch_id").collect()
        full_count = PREPARED_SOURCES[source][2]
        if any(row.batch_id is None for row in monthly) or sum(row["count"] for row in monthly) != full_count:
            raise ValueError(f"{source}: monthly batches do not cover all {full_count} prepared receipts")
        counts = {row.batch_id: row["count"] for row in monthly}
        months = range(min(counts), max(counts) + 1)
        calibration = [r for r in pilot["calibration"] if r["source"] == source
                       and r["step"] > 0 and r["policy"].startswith("certified_")]
        profiles = {size: [r for r in calibration if r["capacity"] == size]
                    for size in pilot["settings"]["candidate_capacities"]}
        pilot_end = max(r["date"][:7] for r in calibration)
        sizing = BufferCosts(profiles)
        reference = {}
        source_records = []
        print(f"{source}: replaying {full_count:,} receipts across {len(months)} calendar months", flush=True)
        for policy in POLICIES:
            state, published = None, None
            for step, month in enumerate(months):
                start = perf_counter()
                low = month - WINDOW_MONTHS + 1

                def snapshot():
                    return receipts.filter(F.col("batch_id").between(low, month)).select("batch_id", "items")

                tracking = mining = rebuild = 0.0
                fits, resize = 0, None
                if policy.startswith("certified_"):
                    use_adaptive = policy == "certified_adaptive"
                    previous = state.capacity if state is not None else None
                    incoming = receipts.filter(F.col("batch_id") == month).select("items")
                    outcome = process(month, incoming, [low - 1], snapshot, K, CAPACITY, state,
                                      PARTITIONS, sizing.choose if use_adaptive else None)
                    if use_adaptive:
                        sizing.observe(previous, outcome)
                    state, decision, resize = outcome.state, outcome.decision, outcome.resize
                    published, fits = state.published, outcome.fits
                    tracking, mining, rebuild = (outcome.tracking_seconds, outcome.mining_seconds,
                                                 outcome.rebuild_seconds)
                elif policy == "every_batch" or step % PERIOD == 0:
                    active = snapshot().cache()
                    try:
                        ranking = full_search(active, K, K, PARTITIONS)
                    finally:
                        active.unpersist()
                    published, decision, fits = ranking.published, "refresh", ranking.fits
                    mining = perf_counter() - start
                else:
                    decision = "reuse"

                elapsed = perf_counter() - start
                if policy == "every_batch":
                    reference[month] = published
                expected = reference[month]
                exact = published == expected
                if policy != "periodic" and not exact:
                    raise AssertionError(f"{source} {policy} {month_label(month)} disagrees with full search")
                cutoff = min(expected.values()) if len(expected) >= K else None
                record = dict(source=source, split="full_history", policy=policy, step=step,
                              month=month_label(month), after_pilot=month_label(month) > pilot_end,
                              incoming=counts.get(month, 0),
                              window_receipts=sum(counts.get(m, 0) for m in range(low, month + 1)),
                              decision=decision, exact=exact, seconds=elapsed, fits=fits,
                              kth_support=cutoff, patterns=len(published),
                              tracking_seconds=tracking, mining_seconds=mining, rebuild_seconds=rebuild,
                              capacity=state.capacity if state else None,
                              outsider_bound=state.outsider_bound if state else None,
                              admitted_since_refresh=state.admitted if state else None)
                if resize is not None:
                    record["resize"] = resize
                source_records.append(record)
                if (step + 1) % 6 == 0:
                    print(f"{source} {policy}: {step + 1}/{len(months)} months", flush=True)

            checked = source_records[-len(months):]
            assert sum(r["incoming"] for r in checked) == full_count
            print(f"{source} {policy}: {sum(r['exact'] for r in checked)}/{len(months)} exact, "
                  f"{sum(r['decision'] == 'refresh' for r in checked)} searches, "
                  f"{sum(r['seconds'] for r in checked):.1f} s", flush=True)
            save(checked)
    finally:
        receipts.unpersist()


def run(spark, pilot_path, output):
    pilot = json.loads(pilot_path.read_text(encoding="utf-8"))
    settings = dict(k=K, fixed_capacity=CAPACITY, period=PERIOD, window_months=WINDOW_MONTHS,
                    partitions=PARTITIONS, spark=spark.version, master=spark.sparkContext.master,
                    batch="one calendar month; initial windows grow until three months are available",
                    adaptive_calibration=str(pilot_path),
                    adaptive_note="seeded from earlier small-batch calibration, then updated from prior "
                                  "monthly observations; pilot months flagged in the results",
                    repeats=1, timing="includes policy work and initial refresh; excludes shared Parquet "
                                      "loading, calendar grouping and correctness comparison")
    batches = []
    output.parent.mkdir(parents=True, exist_ok=True)

    def save(records):
        batches.extend(records)
        post_pilot = [dict(row, split="after_pilot") for row in batches if row["after_pilot"]]
        report = dict(settings=settings, batches=batches, summary=summarize(batches),
                      summary_after_pilot=summarize(post_pilot))
        temporary = output.with_suffix(".tmp")
        temporary.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8", newline="\n")
        temporary.replace(output)

    for source in SOURCES:
        replay(spark, source, pilot, save)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pilot", type=Path, default=Path("evaluation/adaptive.json"))
    parser.add_argument("--output", type=Path, default=Path("evaluation/full_history.json"))
    args = parser.parse_args()
    spark = SparkSession.builder.appName("Full retail history benchmark").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    try:
        run(spark, args.pilot, args.output)
    finally:
        spark.stop()
