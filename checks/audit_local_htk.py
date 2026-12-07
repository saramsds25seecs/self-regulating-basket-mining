"""Audit the held-out HTK rankings by vertical enumeration at the published cutoff."""
from collections import defaultdict
from itertools import chain
import json
from pathlib import Path

from pyspark.sql import SparkSession
from experiments.benchmark_local_htk import deliver
from experiments.benchmark_htk import SOURCES
from pipeline.htk_search import rank_baskets


def frequent(baskets, threshold):
    singles = defaultdict(set)
    for tid, basket in enumerate(baskets):
        for item in basket:
            singles[item].add(tid)
    result = {}

    def visit(prefix, tails):
        for index, (item, ids) in enumerate(tails):
            pattern = prefix + (item,)
            result[pattern] = len(ids)
            extensions = []
            for other, tids in tails[index+1:]:
                overlap = ids & tids
                if len(overlap) >= threshold:
                    extensions.append((other, overlap))
            visit(pattern, extensions)

    visit((), sorted((i,t) for i,t in singles.items() if len(t) >= threshold))
    return result


def run(spark, output=Path("evaluation/local_htk_audit.json")):
    results = []
    for window, ks in [(1024,(10,25)), (4096,(10,25)), (8192,(100,1000))]:
        for source in SOURCES:
            _, batches = deliver(spark, source, window, 6, True)
            active = {}
            for step, (end, incoming, _) in enumerate(batches):
                active.pop(end-window//16, None)
                active.update(incoming)
                baskets = list(chain.from_iterable(active.values()))
                for k in ks:
                    rank = rank_baskets(baskets, k, 2*k)
                    # Enumerate to the outsider bound to verify the first excluded rank.
                    cutoff = max(1, rank.outsider_bound)
                    counts = frequent(baskets, cutoff)
                    ranked = sorted(counts.items(), key=lambda x: (-x[1], x[0]))
                    theta = ranked[k-1][1] if len(ranked) >= k else 1
                    assert rank.published == {p:n for p,n in ranked if n >= theta}
                    assert rank.tracked == dict(ranked[:2*k])
                    assert rank.outsider_bound == (ranked[2*k][1] if len(ranked)>2*k else 0)
                    results.append(dict(source=source, window=window, k=k, step=step, theta=theta,
                                        outsider_bound=rank.outsider_bound, published=len(rank.published)))
    output.write_text(json.dumps(results, indent=2)+"\n", newline="\n")


if __name__ == "__main__":
    spark = SparkSession.builder.appName("Audit local HTK pilot").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    try:
        run(spark)
    finally:
        spark.stop()
