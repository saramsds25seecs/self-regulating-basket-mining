"""Summarize raw per-update trials without mixing workloads or timing scopes."""
import csv
import json
from pathlib import Path
from statistics import median

ROOT = Path("evaluation/final_runs")
TABLES = ROOT/"tables"


def write_table(name, rows):
    if not rows:
        return
    TABLES.mkdir(parents=True,exist_ok=True)
    with (TABLES/name).open("w",newline="",encoding="utf8") as stream:
        writer=csv.DictWriter(stream,fieldnames=rows[0].keys(),lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def summarize(run):
    values={}
    for policy in ("scratch","singletons"):
        trials=[t for t in run["trials"] if t["policy"]==policy]
        assert len(trials)==3 and all(t["exact"] for t in trials)
        sample=trials[0]["rows"]
        for t in trials:
            assert [r["decision"] for r in t["rows"]]==[r["decision"] for r in sample]
        def total(key,offset=0):
            return median(sum(row[key] for row in t["rows"][offset:]) for t in trials)
        times=[sum(b["seconds"] for b in t["rows"]) for t in trials]
        prefix="scratch" if policy=="scratch" else "framework"
        for name,value in dict(seconds=median(times),min_seconds=min(times),max_seconds=max(times),
                               local=total("local"),delivery=total("delivery"),mining=total("mining"),
                               tracking=total("tracking"),rebuild=total("rebuild"),
                               certificate=total("certificate"),ordinary_seconds=total("seconds",1),
                               init_seconds=median(t["rows"][0]["seconds"] for t in trials),
                               ordinary_local=total("local",1),
                               init_mining=median(t["rows"][0]["mining"] for t in trials),
                               ordinary_p95_seconds=median(sorted(b["seconds"] for b in t["rows"][1:])[
                                   max(0,(95*(len(t["rows"])-1)+99)//100-1)] for t in trials),
                               peak_mib=max(r["rss_peak_bytes"] for t in trials for r in t["rows"])/2**20).items():
            values[prefix+"_"+name]=value
    n=len(sample)
    skips=sum(b["decision"]=="skip" for b in sample)
    margins=[b["margin"] for b in sample if b["margin"] is not None]
    speed=values["scratch_seconds"]/values["framework_seconds"]
    return dict(n=n,skips=skips,refreshes=n-skips,avoidance=skips/n,
                post_init_avoidance=skips/max(1,n-1),margin_min=min(margins,default=None),
                margin_max=max(margins,default=None),exact=True,
                audited=sum(d["spark_reference"] is not None for d in run["batches"]),
                speedup=speed,reduction=1-1/speed,
                jvm_peak_mib=(run["local_jvm_peak_bytes"] or 0)/2**20,
                harness_wall=run["harness_wall_seconds"],setup=run["setup_seconds"],**values)


def main():
    from datetime import date,timedelta
    history,scaling,failures=[],[],[]
    for path in sorted(ROOT.glob("*.json")):
        data=json.loads(path.read_text())
        if not isinstance(data,dict) or "runs" not in data:
            continue
        for run in data["runs"]:
            row=dict(file=path.name,source=run["source"],k=run["k"],L=run["L"],
                     window=run["window"],batch_size=run["batch_size"],**summarize(run))
            if data["mode"]=="scale":
                scaling.append(row)
            else:
                row.update(first=str(date(1970,1,1)+timedelta(days=run["batches"][0]["batch"])),
                           last=str(date(1970,1,1)+timedelta(days=run["batches"][-1]["batch"])),
                           calendar_days=run["trading_days"],scope=data["mode"])
                history.append(row)
                measured=next(t["rows"] for t in run["trials"] if t["policy"]=="singletons")
                for decision in ("skip","refresh"):
                    pairs=[(d,b) for d,b in zip(run["batches"][1:],measured[1:]) if b["decision"]==decision]
                    margin=[b["margin"] for _,b in pairs if b["margin"] is not None]
                    failures.append(dict(source=run["source"],k=run["k"],decision=decision,count=len(pairs),
                                         zero_margin=sum(m==0 for m in margin),negative_margin=sum(m<0 for m in margin),
                                         unavailable=len(pairs)-len(margin),median_margin=median(margin) if margin else None,
                                         median_admitted=median(d["admitted"] for d,_ in pairs) if pairs else None,
                                         median_expired=median(d["expired"] for d,_ in pairs) if pairs else None,
                                         publications_exceeding_k=sum(b["patterns"]>run["k"] for _,b in pairs)))
    write_table("history.csv",history)
    write_table("scaling.csv",scaling)
    write_table("historical_margins.csv",failures)
    path=ROOT/"ablation.json"
    if path.exists():
        runs=json.loads(path.read_text())
        rows=[]
        for source in sorted({r["source"] for r in runs}):
            trials=[r for r in runs if r["source"]==source]
            for p in trials[0]["policies"]:
                measured=[]
                for trial in trials:
                    policy=trial["policies"][p]
                    assert all(b["exact"] for b in policy)
                    calibration=0
                    if p in ("legacy","expanded"):
                        sizes=("20","40") if p=="legacy" else trial["calibration"].keys()
                        calibration=trial["calibration_input_seconds"]+sum(
                            b["local_seconds"] for size in sizes for b in trial["calibration"][size])
                    local=sum(b.get("local_seconds",b["seconds"]) for b in policy)
                    elapsed=sum(b["seconds"] for b in policy)
                    measured.append((elapsed,local,calibration,elapsed+calibration,
                                     sum(b["decision"]=="skip" for b in policy)))
                rows.append(dict(source=source,policy=p,repeats=len(trials),
                                 evaluation=median(v[0] for v in measured),
                                 min_seconds=min(v[0] for v in measured),max_seconds=max(v[0] for v in measured),
                                 calibration=median(v[2] for v in measured),charged=median(v[3] for v in measured),
                                 skips=median(v[4] for v in measured),batches=7))
        write_table("ablation.csv",rows)


if __name__=="__main__":
    main()
