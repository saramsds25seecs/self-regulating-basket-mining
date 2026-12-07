"""Paired fixed-capacity certificate ablation on the 18 held-out HTK pilots."""
import json
from pathlib import Path
from random import Random
from pyspark.sql import SparkSession
from experiments.benchmark_htk import SOURCES
from experiments.benchmark_local_htk import deliver, replay

RATIOS = (100, 110, 125, 150, 200, 400)
CERTIFICATES = ("receipts", "singletons")


def run(spark, path):
    results = []
    rng = Random(427)
    for window, ks in [(1024, (10,25)), (4096, (10,25)), (8192, (100,1000))]:
        for source in SOURCES:
            dates, batches = deliver(spark, source, window, 6, True)
            for k in ks:
                repeat = 3 if (source, window, k) in {
                    ("online_retail", 4096, 25), ("bakery", 8192, 1000)} else 1
                runs = []
                for trial in range(repeat):
                    ref = []
                    scratch = replay(batches, window, k, "every_batch", None, ref)
                    cases = [(ratio, cert) for ratio in RATIOS for cert in CERTIFICATES]
                    rng.shuffle(cases)
                    for ratio, cert in cases:
                        capacity = (ratio*k + 99)//100
                        rows = replay(batches, window, k, "fixed", capacity, ref, certificate=cert)
                        runs.append(dict(trial=trial, ratio=ratio, certificate=cert, batches=rows))
                    runs.append(dict(trial=trial, ratio=None, certificate="scratch", batches=scratch))
                results.append(dict(source=source, window=window, k=k, dates=dates, runs=runs))
                tmp = path.with_suffix(".tmp")
                tmp.write_text(json.dumps(results, separators=(",",":"))+"\n", newline="\n")
                tmp.replace(path)
                print(source, window, k, "finished", flush=True)


if __name__ == "__main__":
    spark = SparkSession.builder.appName("HTK certificate and capacity pilots").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    try:
        run(spark, Path("evaluation/certificate_capacity.json"))
    finally:
        spark.stop()
