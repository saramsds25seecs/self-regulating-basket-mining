"""Compare certificate, allocation and earlier distributed tracking on matched windows."""
import argparse
import json
from pathlib import Path
from time import perf_counter
from pyspark.sql import SparkSession, functions as F
from experiments.benchmark_local_htk import deliver, replay
from experiments.benchmark_htk import prepare, SOURCES
from pipeline.adaptive import BufferCosts
from pipeline.calibrated_capacity import CalibratedCapacity
from pipeline.fixed_htk import REPRESENTATION
from pipeline.htk_search import rank_baskets
from pipeline.refresh import process


def distributed_engine(frame,k,capacity,partitions):
    start=perf_counter()
    baskets=[tuple(r.items) for r in frame.select("items").collect()]
    transfer=perf_counter()-start
    ranked=rank_baskets(baskets,k,capacity,REPRESENTATION)
    ranked.transfer_seconds=transfer
    return ranked


def run(spark,source,trial=0):
    window,k = 1024,10
    capacity=(5*k+3)//4
    input_start=perf_counter()
    early_dates,early=deliver(spark,source,window,3,False)
    calibration_input_seconds=perf_counter()-input_start
    late_dates,late=deliver(spark,source,window,6,True)
    assert early_dates["last_date"] < late_dates["first_date"]
    first, reference=[],[]
    def replay_mode(*args,**kwargs):
        return replay(*args,**kwargs,mode=REPRESENTATION)
    replay_mode(early,window,k,"every_batch",None,first)
    sizes=(10,11,13,15,20,40)
    calibration={size:replay_mode(early,window,k,"calibration",size,first,certificate="singletons")
                 for size in sizes}
    policies={"scratch":replay_mode(late,window,k,"every_batch",None,reference)}
    certs=("receipts","singletons")
    for cert in (certs if trial%2==0 else reversed(certs)):
        policies[cert]=replay_mode(late,window,k,"fixed",capacity,reference,certificate=cert)
    for label,chooser in (("legacy",BufferCosts({s:calibration[s][1:] for s in (20,40)})),
                          ("expanded",CalibratedCapacity(calibration))):
        policies[label]=replay_mode(late,window,k,label,capacity,reference,chooser,certificate="singletons")
    frame,_=prepare(spark,source,window,6,True)
    state=None
    rows=[]
    try:
        for step,(end,_,_) in enumerate(late):
            started=perf_counter()
            active=lambda:frame.filter(F.col("batch_id").between(step,end))
            result=process(end,frame.filter(F.col("batch_id")==end),[step-1],active,k,capacity,state,
                           engine=distributed_engine)
            elapsed=perf_counter()-started
            state=result.state
            assert state.published==reference[step]
            rows.append(dict(seconds=elapsed,exact=True,tracking=result.tracking_seconds,
                             rebuild=result.rebuild_seconds,mining=result.mining_seconds,
                             transfer=result.transfer_seconds,decision=result.decision))
    finally:
        frame.unpersist()
    policies["spark_tracking_receipts"]=rows
    return dict(source=source,trial=trial,window=window,k=k,L=capacity,early=early_dates,late=late_dates,
                calibration_input_seconds=calibration_input_seconds,
                calibration=calibration,policies=policies)


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--output",type=Path,required=True)
    p.add_argument("--source",choices=SOURCES,nargs="+",default=list(SOURCES))
    p.add_argument("--repeats",type=int,default=1)
    args=p.parse_args()
    if args.output.exists():
        p.error("Choose a new output file")
    spark=SparkSession.builder.appName("HTK ablations").getOrCreate()
    try:
        results=[]
        args.output.parent.mkdir(parents=True,exist_ok=True)
        for s in args.source:
            for trial in range(args.repeats):
                results.append(run(spark,s,trial))
                tmp=args.output.with_suffix(".tmp")
                tmp.write_text(json.dumps(results,indent=2)+"\n",newline="\n")
                tmp.replace(args.output)
                print(s,trial,"verified",flush=True)
    finally:
        spark.stop()
