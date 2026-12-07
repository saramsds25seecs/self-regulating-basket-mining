"""Profile the original Spark tracker and rebuild on a pilot window."""
import json
from pathlib import Path
from time import perf_counter, process_time
from unittest.mock import patch

import pyspark.sql.dataframe as dataframe
from pyspark.sql import SparkSession, functions as F

from experiments.benchmark_htk import prepare
from pipeline.counts import Counts
from pipeline.htk_search import htk_search


def measure(sc, label, operation):
    original = dataframe._load_from_socket
    samples = []

    def socket_rows(*args):
        start, cpu = perf_counter(), process_time()
        rows = list(original(*args))
        samples.append(dict(seconds=perf_counter()-start, driver_cpu=process_time()-cpu,
                            rows=len(rows)))
        return rows

    sc.setJobGroup(label, label)
    start, cpu = perf_counter(), process_time()
    with patch.object(dataframe, "_load_from_socket", socket_rows):
        result = operation()
    wall, driver_cpu = perf_counter()-start, process_time()-cpu
    tracker = sc.statusTracker()
    stages = {int(stage) for job in tracker.getJobIdsForGroup(label)
              for stage in tracker.getJobInfo(job).stageIds}
    store = sc._jsc.sc().statusStore()
    tasks = []
    for stage in sorted(stages):
        attempt = tracker.getStageInfo(stage).currentAttemptId
        iterator = store.taskList(stage, attempt, 10000).iterator()
        while iterator.hasNext():
            task = iterator.next()
            if task.taskMetrics().isEmpty():
                continue
            m = task.taskMetrics().get()
            tasks.append(dict(stage=stage, duration_ms=task.duration().get(),
                              scheduler_delay_ms=task.schedulerDelay(),
                              executor_run_ms=m.executorRunTime(), executor_cpu_ns=m.executorCpuTime(),
                              deserialize_ms=m.executorDeserializeTime(),
                              result_serialize_ms=m.resultSerializationTime(), result_bytes=m.resultSize()))
    return result, dict(wall_seconds=wall, driver_cpu_seconds=driver_cpu, socket_collect=samples, tasks=tasks)


if __name__ == "__main__":
    spark = SparkSession.builder.appName("Profile HTK support state").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    try:
        from experiments.benchmark import SOURCES
        rows = []
        for source in SOURCES:
            frame, _ = prepare(spark, source, 4096, 1, True)
            active = frame.filter(F.col("batch_id") < 256).cache()
            active.count()
            tracked = htk_search(active, 25, 50).tracked
            state, rebuild = measure(spark.sparkContext, source+"-rebuild",
                                     lambda: Counts.rebuild(255, active, tracked))
            _, update = measure(spark.sparkContext, source+"-update",
                                lambda: state.advance(256, frame.filter(F.col("batch_id")==256), [0]))
            rows.append(dict(source=source, rebuild=rebuild, update=update))
            active.unpersist()
            frame.unpersist()
        Path("evaluation/htk_state_profile.json").write_text(json.dumps(rows, indent=2)+"\n", newline="\n")
    finally:
        spark.stop()
