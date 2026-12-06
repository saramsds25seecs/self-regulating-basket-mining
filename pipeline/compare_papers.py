"""Measure the paper implementations on their native objectives."""

import argparse
from collections import Counter
from fractions import Fraction
from itertools import combinations, groupby
import json
import math
from pathlib import Path
import sys
from time import perf_counter

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from miners.aetl import aetlm, audit, candidates
from miners.mc_icfim import evaluate, mc_icfim, mine_closed, tidmasks
from miners.pihaupa import independent_utility, pihaupa
from miners.retail import ARCHIVES, weighted_receipts


CLOSED_SUPPORT = {"Online Retail II": 0.01, "French Bakery": 0.0025, "Square POS": 0.0005}


def arrivals(baskets, dates, updates):
    daily = [(str(day), [basket for _, basket in rows])
             for day, rows in groupby(zip(dates.dt.date, baskets), key=lambda row: row[0])]
    cut = len(daily) - updates
    if cut < 1:
        raise ValueError("Need at least one day before the daily comparison")
    history = [basket for _, chunk in daily[:cut] for basket in chunk]
    return [(daily[cut - 1][0], history), *daily[cut:]]


def utility_rows(workload):
    timings = []

    def timed_batches():
        for _, chunk in workload:
            start = perf_counter()
            yield chunk
            timings.append(perf_counter() - start)

    low, high = Fraction("0.015"), Fraction("0.035")
    snapshots, trace, stats = pihaupa(timed_batches(), low, high)
    rows, history = [], []
    for (day, chunk), seconds, result, event in zip(workload, timings, snapshots, trace):
        history.extend(chunk)
        start = perf_counter()
        exact = independent_utility(history, high)
        reference_seconds = perf_counter() - start
        rows.append(dict(date=day, incoming=len(chunk), receipts=len(history), action=event["action"],
                         tested=len(result), exact_itemsets=len(exact), matches=result == exact,
                         extra=len(result.keys() - exact.keys()), missing=len(exact.keys() - result.keys()),
                         wrong_score=sum(result[p] != exact[p] for p in result.keys() & exact.keys()),
                         seconds=seconds, reference_seconds=reference_seconds))
    return dict(settings=dict(lower=float(low), upper=float(high)), rows=rows, stats=dict(stats))


def closed_rows(workload, ratio):
    rows, history, local, sizes = [], [], [], []
    for day, baskets in workload:
        chunk = [tuple(sorted(basket)) for basket in baskets]
        started = perf_counter()
        local.append(mine_closed(chunk, max(1, math.ceil(ratio * len(chunk)))))
        sizes.append(len(chunk))
        try:
            result, _ = mc_icfim(local, sizes, ratio)
        except MemoryError as exc:
            return dict(support=ratio, rows=rows, stopped_on=day, reason=str(exc))
        seconds = perf_counter() - started
        history.extend(chunk)
        started = perf_counter()
        exact = mine_closed(history, max(1, math.ceil(ratio * len(history))))
        reference_seconds = perf_counter() - started
        quality = evaluate(result, exact, tidmasks(history))
        rows.append(dict(date=day, incoming=len(chunk), receipts=len(history), seconds=seconds,
                         reference_seconds=reference_seconds, found=len(result), exact=len(exact), **quality))
    return dict(support=ratio, rows=rows)


def exact_apriori(baskets, threshold):
    """Count every candidate in one pass per level after counting singles and pairs together."""
    small = Counter()
    for basket in baskets:
        items = sorted(basket)
        small.update((item,) for item in items)
        small.update(combinations(items, 2))
    found = {p: n for p, n in small.items() if n >= threshold}
    level = {p for p in found if len(p) == 2}
    passes, counted = 1, 0
    while level:
        next_counts = {p: 0 for p in candidates(level)}
        if not next_counts:
            break
        counted += len(next_counts)
        passes += 1
        for basket in baskets:
            for p in next_counts:
                if basket.issuperset(p):
                    next_counts[p] += 1
        level = {p for p, n in next_counts.items() if n >= threshold}
        found.update({p: next_counts[p] for p in level})
    return found, passes, counted


def bounds_row(baskets, support):
    threshold = max(1, math.ceil(support * len(baskets)))
    started = perf_counter()
    found, intervals, stats = aetlm(baskets, threshold)
    seconds = perf_counter() - started
    started = perf_counter()
    exact, passes, counted = exact_apriori(baskets, threshold)
    reference_seconds = perf_counter() - started
    quality, bad_bounds = audit(baskets, threshold, found, intervals)
    assert quality["false_positive"] == len(found.keys() - exact.keys())
    assert quality["false_negative"] == len(exact.keys() - found.keys())
    return dict(support=support, minimum_count=threshold, baskets=len(baskets), seconds=seconds,
                reference_seconds=reference_seconds, aetl_passes=stats["full_passes"], exact_passes=passes,
                candidates_estimated=len(intervals), aetl_candidates_counted=stats["ambiguous"],
                exact_candidates_counted=counted, aetl_itemsets=len(found), exact_itemsets=len(exact),
                **quality, first_bad_bound=bad_bounds[0] if bad_bounds else None)


def main(output, updates):
    datasets = {}
    for label in ARCHIVES:
        baskets, dates = weighted_receipts(Path("datasets"), label)
        workload = arrivals(baskets, dates, updates)
        result = dict(eligible_receipts=len(baskets), first_date=str(dates.min().date()),
                      last_date=str(dates.max().date()))
        result["pihaupa"] = utility_rows(workload)
        print(f"{label}: PIHAUPA checked {len(workload)} cumulative snapshots", flush=True)
        result["mc_icfim"] = closed_rows(workload, CLOSED_SUPPORT[label])
        print(f"{label}: MC-ICFIM checked {len(result['mc_icfim']['rows'])} cumulative snapshots", flush=True)
        if label == "Online Retail II" and "stopped_on" in result["mc_icfim"]:
            result["mc_icfim_higher_support"] = closed_rows(workload, 0.05)
            count = len(result["mc_icfim_higher_support"]["rows"])
            print(f"{label}: MC-ICFIM at 5% support checked {count} cumulative snapshots", flush=True)
        presence = [frozenset(basket) for basket in baskets]
        thresholds = (0.025, 0.005) if label == "French Bakery" else (0.025,)
        result["aetl"] = [bounds_row(presence, ratio) for ratio in thresholds]
        datasets[label] = result
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(json.dumps(dict(
            settings=dict(daily_updates=updates, daily_scope="final trading days with all earlier receipts "
                          "in the initial cumulative build", aetl_scope="full static snapshot",
                          timing="loading and correctness audits excluded; separately timed fresh references"),
            datasets=datasets), indent=2) + "\n", encoding="utf-8", newline="\n")
        print(f"{label}: compared aETL to exact Apriori at {thresholds}", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=Path("evaluation/papers.json"))
    parser.add_argument("--updates", type=int, default=7)
    args = parser.parse_args()
    if args.updates < 1:
        parser.error("--updates must be positive")
    main(args.output, args.updates)
