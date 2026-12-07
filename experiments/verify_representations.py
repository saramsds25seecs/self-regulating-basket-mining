"""Time HTK representations on early retail windows against independent enumeration."""
import json
from itertools import chain
from pathlib import Path
from random import Random
from statistics import median
from time import perf_counter
from pyspark.sql import SparkSession
from checks.audit_local_htk import frequent
from experiments.benchmark_local_htk import deliver
from experiments.benchmark_htk import SOURCES
from miners.htk import htk_miner

MODES = ("TS","BSN","DTS","DBSN")


def run(spark):
    rows = []
    rng = Random(24)
    for source in SOURCES:
        dates, batches = deliver(spark, source, 4096, 0, False)
        baskets = list(chain.from_iterable(batches[0][1].values()))
        for k in (25,1000):
            depth = (5*k+3)//4+1
            preliminary,_ = htk_miner(baskets,depth,"TS",positive_only=True)
            threshold = min(preliminary.values()) if len(preliminary)>=depth else 1
            exact = frequent(baskets,threshold)
            ranks = sorted(exact.values(),reverse=True)
            for requested in (k,depth):
                cutoff = ranks[requested-1] if len(ranks)>=requested else 1
                expected = {p:n for p,n in exact.items() if n>=cutoff}
                assert len(expected)>=requested or threshold==1
                for trial in range(3):
                    order=list(MODES)
                    rng.shuffle(order)
                    for mode in order:
                        start=perf_counter()
                        actual,_=htk_miner(baskets,requested,mode,positive_only=True)
                        elapsed=perf_counter()-start
                        rows.append(dict(source=source,dates=dates,k=k,requested=requested,mode=mode,
                                         trial=trial,seconds=elapsed,exact=actual==expected,
                                         ties=sum(n==cutoff for n in expected.values())))
    scores={m:sum(median(r["seconds"] for r in rows if r["source"]==s and r["requested"]==d and r["mode"]==m)
                  for s,d in {(r["source"],r["requested"]) for r in rows}) for m in MODES
            if all(r["exact"] for r in rows if r["mode"]==m)}
    return dict(scores=scores,selected=min(scores,key=scores.get),rows=rows)


if __name__=="__main__":
    spark=SparkSession.builder.appName("Verify HTK representations").getOrCreate()
    try:
        result=run(spark)
        Path("evaluation/htk_representations.json").write_text(json.dumps(result,indent=2)+"\n",newline="\n")
        print(result["scores"],result["selected"],flush=True)
    finally:
        spark.stop()
