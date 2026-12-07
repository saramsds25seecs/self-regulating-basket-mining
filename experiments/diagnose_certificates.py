"""Reconstruct pre-decision margins and boundary ties on the high-k pilot."""
import json
from collections import Counter
from itertools import chain
from pathlib import Path
from pyspark.sql import SparkSession
from experiments.benchmark_htk import SOURCES
from experiments.benchmark_local_htk import deliver
from pipeline.local_htk_state import item_masks, matches
from miners.htk import htk_miner


def describe(rows):
    items = Counter(chain.from_iterable(rows))
    return dict(receipts=len(rows), memberships=sum(items.values()), distinct=len(items),
                max_singleton=max(items.values(), default=0))


def diagnose(spark, config):
    k, window = config["k"], config["window"]
    dates, batches = deliver(spark, config["source"], window, 6, True)
    assert dates == config["dates"]
    policies = [r for r in config["runs"] if r["trial"]==0 and r["certificate"]=="singletons"]
    active, states, results = {}, {}, []
    for step,(end, incoming, _) in enumerate(batches):
        expired = active.pop(end-window//16, [])
        active.update(incoming)
        new = list(chain.from_iterable(incoming.values()))
        plus, minus = item_masks(new), item_masks(expired)
        patterns,_ = htk_miner(list(chain.from_iterable(active.values())), 4*k+1,
                               mode="TS", positive_only=True)
        ranks = sorted(patterns.items(), key=lambda x:(-x[1],x[0]))
        levels = Counter(patterns.values())
        for policy in policies:
            L = k*policy["ratio"]//100
            previous = states.get(L)
            record = dict(source=config["source"], step=step, capacity=L, incoming=describe(new),
                          expired=describe(expired), snapshot_theta=ranks[k-1][1],
                          ties_at_k=levels[ranks[k-1][1]], ties_at_L=levels[ranks[L-1][1]],
                          boundary_support=ranks[L-1][1], next_support=ranks[L][1],
                          snapshot_gap=ranks[k-1][1]-ranks[L][1])
            skip = False
            if previous:
                tracked,bound,singles = previous
                tracked = {p:n+matches(p,plus)-matches(p,minus) for p,n in tracked.items()}
                singles.update({i:mask.bit_count() for i,mask in plus.items()})
                theta = sorted(tracked.values(), reverse=True)[k-1]
                growth = max(singles.values(), default=0)
                margin = theta-bound-growth
                skip = margin>0 and theta>0
                record.update(theta=theta, outsider_bound=bound, singleton_bound=growth, margin=margin)
            if skip:
                states[L] = tracked,bound,singles
            else:
                states[L] = dict(ranks[:L]),ranks[L][1],Counter()
            observed = policy["batches"][step]
            assert observed["decision"] == ("skip" if skip else "refresh")
            record.update(decision=observed["decision"], mining_seconds=observed["mining_seconds"],
                          rebuild_seconds=observed["rebuild_seconds"])
            results.append(record)
    return results


if __name__ == "__main__":
    configs = json.loads(Path("evaluation/certificate_capacity.json").read_text())
    spark = SparkSession.builder.appName("Diagnose singleton certificate failures").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    try:
        rows = [row for c in configs if c["k"]==1000 for row in diagnose(spark,c)]
        Path("evaluation/certificate_failures.json").write_text(json.dumps(rows,indent=2)+"\n",newline="\n")
    finally:
        spark.stop()
