"""Replay dated Online Retail II baskets through a Structured Streaming file source."""

import argparse
import json
from datetime import date
from pathlib import Path
from time import perf_counter

from pyspark.sql import SparkSession, functions as F

from pipeline.counts import Counts
from pipeline.frames import read_prepared
from pipeline.mining import full_search
from pipeline.refresh import RefreshState, process


SCHEMA = "batch_id long, items array<string>"


def write_lines(path, rows):
    temporary = path.with_name("." + path.name + ".tmp")
    with temporary.open("w", encoding="utf-8", newline="\n") as stream:
        for row in rows:
            stream.write(json.dumps(row) + "\n")
    temporary.replace(path)


def encode(counts):
    return sorted(counts.items())


def decode(pairs):
    return {tuple(pattern): support for pattern, support in pairs}


def load_state(path):
    record = json.loads(path.read_text(encoding="utf-8"))
    counts = Counts(record["batch_id"], decode(record["totals"]),
                    {int(batch): decode(pairs) for batch, pairs in record["buckets"].items()})
    state = RefreshState(counts, record["outsider_bound"], record["admitted"],
                         record["capacity"], decode(record["published"]))
    return state, record["active_days"]


def replay(spark, root, start, days, window_days, k, capacity, partitions):
    root.mkdir(parents=True, exist_ok=True)
    inbox = root / "incoming"
    inbox.mkdir(exist_ok=True)
    settings = dict(start=str(start), window_days=window_days, k=k, capacity=capacity, partitions=partitions)
    config_path = root / "settings.json"
    if config_path.exists():
        if json.loads(config_path.read_text(encoding="utf-8")) != settings:
            raise ValueError("Use a fresh replay directory when changing settings")
    else:
        write_lines(config_path, [settings])

    committed = sorted(root.glob("batch-*.json"))
    state, active_days = load_state(committed[-1]) if committed else (None, [])

    def day_file(batch_id):
        return inbox / f"{date.fromordinal(batch_id)}.json"

    def on_batch(incoming, stream_id):
        nonlocal state, active_days
        start_time = perf_counter()
        incoming.persist()
        try:
            groups = incoming.groupBy("batch_id").count().take(2)
            if not groups:
                return
            if len(groups) != 1 or groups[0].batch_id is None:
                raise ValueError("Each replay batch must contain exactly one historical date")
            batch_id = groups[0].batch_id
            if state is not None and batch_id <= state.counts.last_batch:
                return
            active = [day for day in active_days if day > batch_id - window_days] + [batch_id]
            expired = set(active_days) - set(active)

            def snapshot():
                return spark.read.schema(SCHEMA).json([day_file(day).as_posix() for day in active])

            result = process(batch_id, incoming, expired, snapshot, k, capacity, state, partitions)
            seconds = perf_counter() - start_time
            reference = snapshot().cache()
            try:
                exact = full_search(reference, k, k, partitions).published == result.state.published
            finally:
                reference.unpersist()
            if not exact:
                raise AssertionError(f"Historical batch {date.fromordinal(batch_id)} disagrees with full search")
            updated = result.state
            event = dict(date=str(date.fromordinal(batch_id)), incoming=groups[0]["count"],
                         capacity=updated.capacity, decision=result.decision,
                         processing_seconds=round(seconds, 4), exact=exact)
            record = dict(event, stream_batch=stream_id, batch_id=batch_id, active_days=active,
                          totals=encode(updated.counts.totals),
                          buckets={day: encode(counts) for day, counts in updated.counts.buckets.items()},
                          outsider_bound=updated.outsider_bound, admitted=updated.admitted,
                          published=encode(updated.published))
            # Commit the ranking and its count state together before the callback completes.
            write_lines(root / f"batch-{batch_id}.json", [record])
            state, active_days = updated, active
            print(json.dumps(event), flush=True)
        finally:
            incoming.unpersist()

    source = read_prepared(spark, "online_retail")
    dates = (source.filter(F.col("batch_date") >= F.lit(start))
             .select("batch_date").distinct().orderBy("batch_date").take(days))
    if not dates:
        raise ValueError(f"No Online Retail II baskets on or after {start}")
    print(f"Historical Online Retail II replay starting at {dates[0].batch_date}", flush=True)
    stream = (spark.readStream.schema(SCHEMA).option("maxFilesPerTrigger", 1)
              .json(inbox.as_posix()).writeStream
              .option("checkpointLocation", (root / "checkpoint").as_posix())
              .foreachBatch(on_batch).start())
    try:
        stream.processAllAvailable()
        for row in dates:
            day = row.batch_date
            batch_id = day.toordinal()
            if state is not None and batch_id <= state.counts.last_batch:
                continue
            target = day_file(batch_id)
            if not target.exists():
                items = (source.filter(F.col("batch_date") == F.lit(day))
                         .orderBy("timestamp", "receipt").select("items"))
                write_lines(target, (dict(batch_id=batch_id, items=row.items) for row in items.toLocalIterator()))
            stream.processAllAvailable()
            if state is None or state.counts.last_batch != batch_id:
                raise RuntimeError(f"Historical batch {day} was not committed")
    finally:
        stream.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=Path("replay/online_retail"))
    parser.add_argument("--start", type=date.fromisoformat, default=date(2011, 11, 1))
    parser.add_argument("--days", type=int, default=5, help="Number of trading dates to release")
    parser.add_argument("--window-days", type=int, default=3, help="Window length in calendar days")
    parser.add_argument("--k", type=int, default=10)
    parser.add_argument("--capacity", type=int, default=40)
    parser.add_argument("--partitions", type=int, default=2)
    args = parser.parse_args()
    if min(args.days, args.window_days, args.partitions) < 1 or not 1 <= args.k <= args.capacity:
        parser.error("Days and partitions must be positive, with 1 <= k <= capacity")
    spark = SparkSession.builder.appName("Historical Online Retail II replay").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    try:
        replay(spark, args.output.resolve(), args.start, args.days,
               args.window_days, args.k, args.capacity, args.partitions)
    finally:
        spark.stop()
