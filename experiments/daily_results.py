"""Combine independently run daily logs and verify full receipt coverage."""

import argparse
from bisect import bisect_right
import json
from pathlib import Path
from statistics import mean
from time import sleep


SOURCES = {"online_retail": 40077, "bakery": 135685, "square": 576242}
POLICIES = ("every_batch", "periodic", "certified_fixed", "certified_adaptive", "htk")


def load_days(path, source):
    days = {}
    # A live process can still be writing the final line.
    for line in path.read_bytes().splitlines(keepends=True):
        if not line.endswith(b"\n"):
            break
        row = json.loads(line)
        if row["source"] != source:
            continue
        policies = days.setdefault(row["step"], {})
        if row["policy"] in policies:
            raise ValueError(f"Duplicate {source} {row['step']} {row['policy']}")
        policies[row["policy"]] = row

    complete = []
    dates, receipts = [], [0]
    for step, policies in sorted(days.items()):
        if set(policies) != set(POLICIES):
            if step != max(days):
                raise ValueError(f"{source}: incomplete earlier day at step {step}")
            break
        if step != len(complete):
            raise ValueError(f"{source}: missing daily update before step {step}")
        baseline = policies["every_batch"]
        if dates and baseline["date"] <= dates[-1]:
            raise ValueError(f"{source}: trading dates are out of order")
        dates.append(baseline["date"])
        receipts.append(receipts[-1] + baseline["incoming"])
        start = bisect_right(dates, baseline["start_exclusive"])
        if receipts[-1] - receipts[start] != baseline["window_receipts"]:
            raise ValueError(f"{source} {step}: receipt history does not reproduce the window size")
        for policy, row in policies.items():
            if any(row[k] != baseline[k] for k in ("date", "incoming", "window_receipts", "start_exclusive", "k")):
                raise ValueError(f"{source} {step} {policy}: inconsistent window")
            if row["exact"] and row["ranking_sha256"] != baseline["ranking_sha256"]:
                raise ValueError(f"{source} {step} {policy}: a claimed match has a different ranking")
        complete.append(policies)
    return complete


def summarize(rows):
    return dict(days=len(rows), exact=sum(r["exact"] is True for r in rows),
                mismatches=sum(r["exact"] is False for r in rows if r["policy"] != "periodic"),
                stale=sum(r["exact"] is False for r in rows if r["policy"] == "periodic"),
                timeouts=sum(r["decision"] == "timeout" for r in rows),
                full_searches=sum(r["decision"] == "refresh" for r in rows),
                fits=sum(r["fits"] for r in rows),
                total_seconds=sum(r["seconds"] for r in rows),
                mean_batch_seconds=mean(r["seconds"] for r in rows),
                max_batch_seconds=max(r["seconds"] for r in rows),
                tracking_seconds=sum(r["tracking_seconds"] for r in rows),
                rebuild_seconds=sum(r["rebuild_seconds"] for r in rows),
                mining_seconds=sum(r["mining_seconds"] for r in rows),
                transfer_seconds=sum(r["transfer_seconds"] for r in rows))


def combine(sources):
    result = dict(settings=dict(k=10, window="(date minus three calendar months, date]",
                                updates="all trading dates; gaps expire by calendar date",
                                ties="all positive-support itemsets at the kth support",
                                timing="Spark startup, common Parquet loading and audits excluded; "
                                       "HTK's Spark-to-Python transfer included in its total",
                                resources="local[2] for each source; separate source runs could overlap"),
                  datasets={})
    for source, path in sources.items():
        complete = load_days(path, source)
        if not complete:
            continue
        days = [snapshot["every_batch"] for snapshot in complete]
        receipts = sum(row["incoming"] for row in days)
        expected = SOURCES[source]
        if receipts > expected:
            raise ValueError(f"{source}: replay contains more than {expected} receipts")
        groups = {policy: [day[policy] for day in complete] for policy in POLICIES}
        result["datasets"][source] = dict(first_date=days[0]["date"], last_date=days[-1]["date"],
                                           days=len(days), receipts=receipts, eligible_receipts=expected,
                                           full_history=receipts == expected,
                                           policies={p: summarize(rows) for p, rows in groups.items()},
                                           batches=[r for day in complete for r in day.values()])
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--online-retail", type=Path, default=Path("evaluation/daily.jsonl"))
    parser.add_argument("--bakery", type=Path, default=Path("evaluation/daily_bakery.jsonl"))
    parser.add_argument("--square", type=Path, default=Path("evaluation/daily_square.jsonl"))
    parser.add_argument("--output", type=Path, default=Path("evaluation/daily_comparison.json"))
    parser.add_argument("--wait-full", action="store_true",
                        help="Refresh the report once a minute until all source logs cover their full history")
    args = parser.parse_args()
    paths = {source: getattr(args, source) for source in SOURCES}
    args.output.parent.mkdir(parents=True, exist_ok=True)
    previous = None
    while True:
        result = combine(paths)
        progress = {source: run["days"] for source, run in result["datasets"].items()}
        if progress != previous:
            temporary = args.output.with_suffix(".tmp")
            temporary.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8", newline="\n")
            temporary.replace(args.output)
            for source, run in result["datasets"].items():
                print(f"{source}: {run['days']} days through {run['last_date']}, "
                      f"{run['receipts']:,}/{run['eligible_receipts']:,} receipts", flush=True)
            previous = progress
        if not args.wait_full or all(result["datasets"].get(s, {}).get("full_history") for s in SOURCES):
            break
        sleep(60)
