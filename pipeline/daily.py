"""Replay trading days through Spark and HTK-Miner on the same active window."""

import argparse
from calendar import monthrange
from datetime import date
import hashlib
import json
from pathlib import Path
import sys
from time import perf_counter

from pyspark.sql import SparkSession, functions as F

from adaptive import BufferCosts
from benchmark import CAPACITY, K, PARTITIONS, PERIOD, SOURCES, summarize
from frames import read_prepared
from mining import full_search
from preprocess import SOURCES as PREPARED
from refresh import process

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from miners.htk import Timeout, htk_miner


POLICIES = ("every_batch", "periodic", "certified_fixed", "certified_adaptive", "htk")


def start_exclusive(day):
    """Subtract three calendar months, clamping to the last day if needed."""
    year, month = divmod(day.year * 12 + day.month - 4, 12)
    return date(year, month + 1, min(day.day, monthrange(year, month + 1)[1]))


def differences(actual, expected):
    return dict(extra=len(actual.keys() - expected.keys()),
                missing=len(expected.keys() - actual.keys()),
                wrong_support=sum(actual[p] != expected[p] for p in actual.keys() & expected.keys()))


def digest(items):
    return hashlib.sha256(json.dumps(sorted(items.items())).encode()).hexdigest()


def replay(spark, source, pilot, save, max_days=None):
    frame = (read_prepared(spark, source)
             .select("items", F.datediff("batch_date", F.lit(date(1970, 1, 1))).alias("batch_id"))
             .persist())
    try:
        calendar = frame.groupBy("batch_id").count().orderBy("batch_id").collect()
        total = PREPARED[source][2]
        if sum(row["count"] for row in calendar) != total or any(row.batch_id is None for row in calendar):
            raise ValueError(f"{source}: dates do not cover all {total} prepared receipts")
        calendar = calendar[:max_days]
        sample = [row for row in pilot["calibration"]
                  if row["source"] == source and row["step"] > 0 and row["policy"].startswith("certified_")]
        calibration = {size: [r for r in sample if r["capacity"] == size]
                       for size in pilot["settings"]["candidate_capacities"]}
        sizing = BufferCosts(calibration)
        pilot_end = max(row["date"] for row in sample)
        state = {"certified_fixed": None, "certified_adaptive": None}
        periodic = None
        active_days = {}
        epoch = date(1970, 1, 1).toordinal()
        print(f"{source}: {len(calendar)} trading days, {sum(r['count'] for r in calendar):,} receipts", flush=True)

        for step, row in enumerate(calendar):
            batch_id = row.batch_id
            day = date.fromordinal(epoch + batch_id)
            low = start_exclusive(day).toordinal() - epoch
            expired = [old for old in active_days if old <= low]
            for old in expired:
                del active_days[old]
            active_days[batch_id] = row["count"]
            window_size = sum(active_days.values())

            def snapshot():
                return frame.filter((F.col("batch_id") > low) & (F.col("batch_id") <= batch_id))

            for policy in POLICIES:
                started = perf_counter()
                tracking = mining = rebuild = transfer = 0.0
                fits = 0
                capacity = resize = None
                decision = "refresh"
                if policy in state:
                    previous = state[policy]
                    adaptive = policy == "certified_adaptive"
                    incoming = frame.filter(F.col("batch_id") == batch_id).select("items")
                    result = process(batch_id, incoming, expired, snapshot, K, CAPACITY, previous,
                                     PARTITIONS, sizing.choose if adaptive else None)
                    if adaptive:
                        sizing.observe(previous.capacity if previous else None, result)
                    state[policy] = result.state
                    published, decision, fits = result.state.published, result.decision, result.fits
                    tracking, mining, rebuild = (result.tracking_seconds, result.mining_seconds,
                                                 result.rebuild_seconds)
                    capacity, resize = result.state.capacity, result.resize
                elif policy == "htk":
                    baskets = [tuple(basket.items) for basket in snapshot().select("items").collect()]
                    transfer = perf_counter() - started
                    mine_start = perf_counter()
                    try:
                        raw, _ = htk_miner(baskets, K, "TS", deadline=mine_start + 40)
                        # The notebook port can emit zero-support combinations when the window is too small.
                        published = {pattern: n for pattern, n in raw.items() if n > 0}
                    except Timeout:
                        decision, published = "timeout", None
                    mining = perf_counter() - mine_start
                    if len(baskets) != window_size:
                        raise AssertionError(f"{source} {day}: HTK received the wrong window size")
                elif policy == "periodic" and step % PERIOD:
                    published, decision = periodic, "reuse"
                else:
                    active = snapshot().cache()
                    try:
                        ranking = full_search(active, K, K, PARTITIONS)
                    finally:
                        active.unpersist()
                    published, fits = ranking.published, ranking.fits
                    mining = perf_counter() - started
                    if policy == "every_batch":
                        expected = published
                    else:
                        periodic = published

                elapsed = perf_counter() - started
                mismatch = differences(published, expected) if published is not None else None
                exact = not any(mismatch.values()) if mismatch is not None else None
                record = dict(source=source, split="daily", policy=policy, step=step, date=str(day),
                              after_pilot=str(day) > pilot_end, start_exclusive=str(start_exclusive(day)),
                              incoming=row["count"], window_receipts=window_size, k=K, capacity=capacity,
                              decision=decision, exact=exact, mismatch=mismatch, seconds=elapsed,
                              fits=fits, tracking_seconds=tracking, rebuild_seconds=rebuild,
                              mining_seconds=mining, transfer_seconds=transfer,
                              patterns=len(published) if published is not None else None,
                              ranking_sha256=digest(published) if published is not None else None)
                if resize is not None:
                    record["resize"] = resize
                save(record)
                if exact is False and policy in state:
                    raise AssertionError(f"{source} {day}: {policy} disagrees with full Spark mining")
            if (step + 1) % 25 == 0 or step + 1 == len(calendar):
                print(f"{source}: {step + 1}/{len(calendar)} days checked", flush=True)
    finally:
        frame.unpersist()


def run(spark, pilot, output, sources, max_days, startup):
    output.parent.mkdir(parents=True, exist_ok=True)
    raw = output.with_suffix(".jsonl")
    settings = dict(k=K, fixed_capacity=CAPACITY, interval=PERIOD, partitions=PARTITIONS, sources=sources,
                    max_days=max_days, window="(day minus three calendar months, day], with month-end clamping",
                    updates="dates with eligible receipts, in date order",
                    tie_rule="include every positive-support itemset at or above the kth support",
                    spark=spark.version, master=spark.sparkContext.master, spark_startup_seconds=startup,
                    spark_timing="startup, shared cache and calendar preparation excluded; policy work, "
                                 "collection of ranked results, tracking and rebuilding included",
                    htk_timing="Spark selection, collection to Python and tuple conversion counted as transfer; "
                               "TS mining and positive-support filtering timed separately",
                    htk_deadline="40-second cooperative search deadline from the notebook",
                    adaptive_calibration="seeded with the earlier 16-basket calibration runs; each daily "
                                         "decision uses only calibration and previous measured updates",
                    validation="top-k membership and exact counts compared with every-day Spark outside timers",
                    repeats=1)
    records, completed = [], []
    if raw.exists() or output.exists():
        raise FileExistsError(f"Choose a fresh output path: {output}")
    try:
        with raw.open("w", encoding="utf-8", newline="\n") as log:
            def save(record):
                log.write(json.dumps(record) + "\n")
                log.flush()
                records.append(record)

            for source in sources:
                replay(spark, source, pilot, save, max_days)
                completed.append(source)
    finally:
        completed_rows = [dict(row, exact=bool(row["exact"])) for row in records]
        summary = summarize(completed_rows)
        held_out = summarize([dict(row, split="after_pilot") for row in completed_rows if row["after_pilot"]])
        for row in summary + held_out:
            group = [r for r in records if (r["source"], r["policy"]) == (row["source"], row["policy"])
                     and (row["split"] == "daily" or r["after_pilot"])]
            row["timeouts"] = sum(r["exact"] is None for r in group)
            row["stale"] -= row["timeouts"]
            row["transfer_seconds"] = sum(r["transfer_seconds"] for r in group)
        output.write_text(json.dumps(dict(settings=settings, completed_sources=completed,
                                         summary=summary, summary_after_pilot=held_out),
                                     indent=2) + "\n", encoding="utf-8", newline="\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", choices=SOURCES, action="append")
    parser.add_argument("--max-days", type=int, help="Run a bounded check instead of the full history")
    parser.add_argument("--pilot", type=Path, default=Path("evaluation/adaptive.json"))
    parser.add_argument("--output", type=Path, default=Path("evaluation/daily.json"))
    args = parser.parse_args()
    if args.max_days is not None and args.max_days < 1:
        parser.error("--max-days must be positive")
    pilot = json.loads(args.pilot.read_text(encoding="utf-8"))
    start = perf_counter()
    spark = SparkSession.builder.appName("Daily retail mining benchmark").getOrCreate()
    startup = perf_counter() - start
    spark.sparkContext.setLogLevel("ERROR")
    try:
        run(spark, pilot, args.output, args.source or SOURCES, args.max_days, startup)
    finally:
        spark.stop()
