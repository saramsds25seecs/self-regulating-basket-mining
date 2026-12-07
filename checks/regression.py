"""Run the mining, rolling-window and Spark reference checks sequentially."""
import json
from pathlib import Path
import runpy
from tempfile import TemporaryDirectory
from pyspark.sql import SparkSession

from checks import audit_local_htk, check_counts, check_htk_refresh, check_local_htk, check_mining, check_refresh


def main():
    from checks.check_final_htk import check
    check()
    check_local_htk.check()
    runpy.run_module("checks.check_singleton_certificate", run_name="__main__")
    spark = SparkSession.builder.appName("Basket mining regression checks").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    try:
        check_counts.check(spark)
        check_mining.check(spark)
        for adaptive in (False, True):
            check_refresh.check(spark, adaptive)
            check_htk_refresh.check_replay(spark, adaptive)
        with TemporaryDirectory() as work:
            output = Path(work)/"audit.json"
            audit_local_htk.run(spark, output)
            assert json.loads(output.read_text()) == json.loads(Path("evaluation/local_htk_audit.json").read_text())
        print("All 126 retail audit records reproduced", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
