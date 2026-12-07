"""Compare local HTK policies with identical Spark bucket delivery costs."""
import json
from collections import defaultdict
from itertools import chain
from pathlib import Path
from time import perf_counter

from pyspark.sql import SparkSession, functions as F
from pipeline.adaptive import BufferCosts
from experiments.benchmark_htk import BATCH_SIZE, POLICIES, SOURCES, prepare
from pipeline.local_htk_state import LocalWindow
from miners.htk import htk_miner


def deliver(spark, source, window, steps, tail, *, after_date=None):
    frame, dates = prepare(spark, source, window, steps, tail, after_date=after_date)
    batches = []
    try:
        for step in range(steps+1):
            end = window // BATCH_SIZE - 1 + step
            start = perf_counter()
            lo = end if step else 0
            rows = frame.where(F.col("batch_id").between(lo, end)).select("batch_id", "items").collect()
            buckets = defaultdict(list)
            for row in rows:
                buckets[row.batch_id].append(tuple(row.items))
            batches.append((end, dict(sorted(buckets.items())), perf_counter()-start))
    finally:
        frame.unpersist()
    return dates, batches


def replay(batches, window, k, policy, capacity, reference, sizing=None, *, certificate=None, mode="TS"):
    state = LocalWindow(certificate or "receipts", mode=mode)
    active, records = {}, []
    for step, (end, incoming, transfer) in enumerate(batches):
        start = perf_counter()
        expired = end - window // BATCH_SIZE
        if policy == "every_batch":
            active.pop(expired, None)
            active.update(incoming)
            ranking, _ = htk_miner(list(chain.from_iterable(active.values())), k, mode=mode, positive_only=True)
            mining = perf_counter()-start
            reference.append(ranking)
            decision, tracking, rebuild, resize = "refresh", 0, 0, None
        else:
            previous = state.capacity
            out = state.update(end, incoming, [expired], k, capacity, sizing)
            if sizing:
                sizing.observe(previous, out)
            ranking = state.published
            decision, tracking, mining, rebuild, resize = (out.decision, out.tracking_seconds,
                                                          out.mining_seconds, out.rebuild_seconds, out.resize)
        elapsed = perf_counter()-start
        if ranking != reference[step]:
            raise AssertionError((window, k, policy, step))
        records.append(dict(step=step, exact=True, patterns=len(ranking), decision=decision,
                            tracking_seconds=tracking, rebuild_seconds=rebuild, mining_seconds=mining,
                            delivery_seconds=transfer, local_seconds=elapsed, seconds=elapsed+transfer,
                            capacity=state.capacity, resize=resize))
        if certificate and policy != "every_batch":
            records[-1]["certificate_seconds"] = out.certificate_seconds
    return records


def run(spark, output):
    runs = []
    for window, ks in [(1024, (10, 25)), (4096, (10, 25)), (8192, (100, 1000))]:
        for source in SOURCES:
            early_dates, early = deliver(spark, source, window, 3, False)
            late_dates, late = deliver(spark, source, window, 6, True)
            assert early_dates["last_date"] < late_dates["first_date"]
            for k in ks:
                first, last = [], []
                replay(early, window, k, "every_batch", None, first)
                calibration = {size: replay(early, window, k, "calibration", size, first)
                               for size in (2*k, 4*k)}
                sizing = BufferCosts({size: rows[1:] for size, rows in calibration.items()})
                policies = {p: replay(late, window, k, p, 2*k, last,
                                      sizing if p == "certified_adaptive" else None) for p in POLICIES}
                runs.append(dict(source=source, window=window, k=k, calibration_dates=early_dates,
                                 held_out_dates=late_dates, calibration=calibration, policies=policies))
                temp = output.with_suffix(".tmp")
                temp.write_text(json.dumps(runs, indent=2)+"\n", newline="\n")
                temp.replace(output)
                print(source, window, k, "complete", flush=True)


if __name__ == "__main__":
    spark = SparkSession.builder.appName("Incremental HTK pilot").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    try:
        run(spark, Path("evaluation/local_htk_pilot.json"))
    finally:
        spark.stop()
