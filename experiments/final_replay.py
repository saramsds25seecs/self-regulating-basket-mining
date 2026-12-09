"""Stage Spark windows, then time scratch and certified HTK in serial workers."""
import argparse
from collections import defaultdict
from datetime import date
import json
import os
from pathlib import Path
import pickle
import subprocess
import sys
import psutil
from tempfile import TemporaryDirectory
from time import perf_counter

from pyspark.sql import SparkSession, Window, functions as F
from pyspark.ml.fpm import FPGrowth
from pipeline.fixed_htk import scratch_htk
from pipeline.windows import digest, start_exclusive
from pipeline.frames import read_prepared
from pipeline.mining import full_search
from pipeline.preprocess import SOURCES

EPOCH = date(1970, 1, 1).toordinal()


def audit_ranking(frame, k):
    """Enumerate independently in Spark at the scratch ranking's support cutoff."""
    baskets = [tuple(r.items) for r in frame.collect()]
    expected = scratch_htk(baskets, k)
    threshold = min(expected.values()) if len(expected) >= k else 1
    if not baskets:
        return digest({}), threshold
    miner = FPGrowth(itemsCol="items", minSupport=(threshold-.5)/len(baskets), numPartitions=2)
    ranked = miner.fit(frame).freqItemsets.collect()
    return digest({tuple(sorted(r.items)):r.freq for r in ranked}), threshold


def daily_plan(frame, history, length):
    calendar = frame.groupBy("bucket").count().orderBy("bucket").collect()
    ids = [r.bucket for r in calendar]
    def lower(i):
        return start_exclusive(date.fromordinal(i+EPOCH)).toordinal()-EPOCH
    start = 0 if history else next(j for j,i in enumerate(ids) if lower(i)>=ids[0])
    chosen = ids[start:] if history else ids[start:start+length]
    return [(i,lower(i)) for i in chosen], sum(r["count"] for r in calendar), len(ids)


def stage(frame, plan, folder, k, audit):
    sizes, details = {}, []
    for step,(end,low) in enumerate(plan):
        start = perf_counter()
        select = F.col("bucket").between(low+1,end) if step==0 else F.col("bucket")==end
        groups = defaultdict(list)
        for row in frame.filter(select).select("bucket","items").collect():
            groups[row.bucket].append(tuple(row.items))
        expired = [i for i in sizes if i<=low]
        departed = sum(sizes.pop(i) for i in expired)
        sizes.update({i:len(v) for i,v in groups.items()})
        delivery = perf_counter()-start
        with (folder/f"batch-{step:05}.pkl").open("wb") as stream:
            pickle.dump((end,expired,dict(groups),delivery),stream,protocol=5)
        expected = None
        if audit:
            snapshot = frame.filter(F.col("bucket").between(low+1,end)).select("items")
            expected = digest(full_search(snapshot,k,k,partitions=2).published)
        details.append(dict(batch=end, lower_exclusive=low, admitted=sum(map(len,groups.values())),
                            expired=departed, active=sum(sizes.values()), spark_reference=expected))
    return details


def compare(folder, details, k, capacity, repeats, ablation, checkpoint):
    trials = []
    reference = None
    policies = ["scratch","singletons"] + (["receipts"] if ablation else [])
    for trial in range(repeats):
        order = policies[trial%len(policies):]+policies[:trial%len(policies)]
        for policy in order:
            output = folder/"worker.json"
            log = checkpoint/f"{trial}-{policy}.jsonl"
            worker_wall = None
            if log.exists():
                rows = [json.loads(line) for line in log.read_text().splitlines()]
                if len(rows) != len(details):
                    raise ValueError(f"Incomplete trial checkpoint: {log}")
            else:
                worker_start = perf_counter()
                subprocess.run([sys.executable,"-m","experiments.final_worker",str(folder),policy,
                                str(k),str(capacity),str(output)],check=True,
                               env={**os.environ,"HTK_PROGRESS":str(log)})
                worker_wall = perf_counter()-worker_start
                rows = json.loads(output.read_text())
            if [r["batch"] for r in rows] != [d["batch"] for d in details]:
                raise ValueError(f"Checkpoint dates differ: {log}")
            actual = [r["ranking"] for r in rows]
            if reference is None:
                reference = actual
            if actual != reference or any(d["spark_reference"] and d["spark_reference"] != r["ranking"]
                                          for d,r in zip(details,rows,strict=True)):
                raise AssertionError(f"Ranking mismatch in {policy} trial {trial}")
            trials.append(dict(policy=policy,trial=trial,exact=True,rows=rows,worker_wall_seconds=worker_wall))
    return trials


def settings(args):
    if args.mode != "scale":
        return [(None,args.k,None)]
    # One changed coordinate at a time around the common center.
    matrix = [(4096,25,16),(1024,25,16),(8192,25,16),(4096,10,16),
              (4096,100,16),(4096,1000,16),(4096,25,64),(4096,25,256),
              (16384,25,16),(32768,25,16),(65536,25,16),(4096,25,1024)]
    return matrix if args.case is None else [matrix[args.case]]


def evaluate(spark,args,source,window,k,batch):
    started = perf_counter()
    frame = read_prepared(spark,source)
    if window is None:
        frame = frame.withColumn("bucket",F.datediff("batch_date",F.lit(date(1970,1,1)))).persist()
    else:
        keys = ["batch_date","timestamp","receipt"]
        limited = frame.orderBy(*keys).limit(window+(args.days-1)*batch)
        frame = limited.withColumn("bucket",F.floor((F.row_number().over(Window.orderBy(*keys))-1)/batch)).persist()
    try:
        if window is None:
            plan,total,days = daily_plan(frame,args.mode=="history",args.days)
            if total != SOURCES[source][2]:
                raise ValueError("Calendar receipt total differs from preprocessing")
        else:
            total = frame.count()
            if total != window+(args.days-1)*batch:
                raise ValueError("Incomplete scaling slice")
            days = None
            plan = [(window//batch-1+i,i-1) for i in range(args.days)]
        setup = perf_counter()-started
        capacity = args.capacity if args.capacity is not None else (5*k+3)//4
        with TemporaryDirectory() as temp:
            folder = Path(temp)
            checkpoint=args.output.parent/(args.output.stem+".progress")/f"{source}-{k}-{window}-{batch}"
            checkpoint.mkdir(parents=True,exist_ok=args.resume)
            if args.resume and (checkpoint/"batches.json").exists():
                details=json.loads((checkpoint/"batches.json").read_text())
                if any((d["batch"],d["lower_exclusive"]) != p for d,p in zip(details,plan,strict=True)):
                    raise ValueError("Checkpoint window plan differs")
                setup = None
            else:
                details = stage(frame,plan,folder,k,args.mode=="pilot" or args.audit)
                (checkpoint/"batches.json").write_text(json.dumps(details))
            trials = compare(folder,details,k,capacity,args.repeats,args.ablation,checkpoint)
            if args.sample_audit:
                rows=next(t["rows"] for t in trials if t["policy"]=="singletons")
                selected={0,max(range(len(rows)),key=lambda j:details[j]["expired"])}
                for predicate in (lambda r:r["decision"]=="skip",lambda r:r["decision"]=="refresh",
                                  lambda r:r["patterns"]>k):
                    hit=next((j for j,r in enumerate(rows) if j and predicate(r)),None)
                    if hit is not None:
                        selected.add(hit)
                for j in sorted(selected):
                    end,low=plan[j]
                    snap=frame.filter(F.col("bucket").between(low+1,end)).select("items")
                    details[j]["spark_reference"],details[j]["spark_audit_support"]=audit_ranking(snap,k)
                    assert details[j]["spark_reference"]==rows[j]["ranking"]
        # For local Spark the Java driver also hosts the executors.
        pid = int(spark._jvm.java.lang.management.ManagementFactory.getRuntimeMXBean().getName().split("@")[0])
        memory = psutil.Process(pid).memory_info()
        return dict(source=source,k=k,L=capacity,window=window,batch_size=batch,
                    local_jvm_rss_bytes=memory.rss,local_jvm_peak_bytes=getattr(memory,"peak_wset",None),
                    harness_wall_seconds=perf_counter()-started,
                    calendar_receipts=total,trading_days=days,setup_seconds=setup,batches=details,trials=trials)
    finally:
        frame.unpersist()


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("mode",choices=["pilot","history","subset","scale"])
    p.add_argument("--output",type=Path,required=True)
    p.add_argument("--source",nargs="+",choices=list(SOURCES),default=list(SOURCES))
    p.add_argument("--k",type=int,default=10)
    p.add_argument("--capacity",type=int)
    p.add_argument("--days",type=int,default=5,help="Pilot length including initialization; ignored for history")
    p.add_argument("--repeats",type=int,default=3)
    p.add_argument("--audit",action="store_true")
    p.add_argument("--case",type=int,choices=range(12),help="Single scaling matrix row, zero-based")
    p.add_argument("--sample-audit",action="store_true")
    p.add_argument("--resume",action="store_true",help="Recover a fully timed comparison awaiting independent audit")
    p.add_argument("--ablation",action="store_true",help="Include the original receipt certificate")
    args=p.parse_args()
    if min(args.days,args.k,args.repeats)<1 or any(args.capacity is not None and args.capacity<k for _,k,_ in settings(args)):
        p.error("Expected positive sizes and L >= k")
    if args.output.exists():
        p.error("Choose a new output file")
    args.output.parent.mkdir(parents=True,exist_ok=True)
    start=perf_counter()
    spark=SparkSession.builder.appName("Fixed HTK evaluation").getOrCreate()
    startup=perf_counter()-start
    spark.sparkContext.setLogLevel("ERROR")
    report=dict(mode=args.mode,spark=spark.version,master=spark.sparkContext.master,
                startup_seconds=startup,representation="BSN",runs=[])
    try:
        for source in args.source:
            for window,k,batch in settings(args):
                if window and window+(args.days-1)*batch>SOURCES[source][2]:
                    report.setdefault("unsupported",[]).append([source,window,k,batch])
                    continue
                report["runs"].append(evaluate(spark,args,source,window,k,batch))
                tmp=args.output.with_suffix(".tmp")
                tmp.write_text(json.dumps(report,indent=2)+"\n",encoding="utf8",newline="\n")
                tmp.replace(args.output)
                print(source,window,k,batch,"verified",flush=True)
    finally:
        spark.stop()


if __name__=="__main__":
    main()
