"""Render vector figures from the final tables and preserved per-update records."""
import csv
import json
from datetime import date,timedelta
from pathlib import Path
from statistics import median
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.backends.backend_pdf import PdfPages
import numpy as np

ROOT=Path("evaluation/final_runs")
NAMES={"online_retail":"Online Retail II","bakery":"French Bakery","square":"Square POS"}
BLUE,ORANGE,GRAY="#176785","#b34e14","#515860"
plt.rcParams.update({"font.family":"DejaVu Sans","font.size":9,"axes.spines.top":False,
                     "axes.spines.right":False,"pdf.fonttype":42,"svg.fonttype":"none"})


def records(name):
    with (ROOT/"tables"/name).open() as f:
        return list(csv.DictReader(f))


def load(path):
    return json.loads(path.read_text(encoding="utf8"))


def page(pdf,fig,title,caption):
    fig.suptitle(title,x=.08,y=.98,ha="left",fontsize=15,fontweight="bold")
    fig.text(.08,.025,caption,fontsize=8,color=GRAY)
    fig.tight_layout(rect=(.04,.09,.99,.9))
    pdf.savefig(fig)
    plt.close(fig)


def dual(ax,x,a,b,labels):
    xx=np.arange(len(x))
    ax.bar(xx-.18,a,.36,color=GRAY,label=labels[0])
    ax.bar(xx+.18,b,.36,color=BLUE,label=labels[1])
    ax.set_xticks(xx,x,rotation=15,ha="right")


def panels():
    return plt.subplots(1,3,figsize=(11,4))


def draw(pdf):
    history=records("history.csv")
    history.sort(key=lambda r:(int(r["k"]),list(NAMES).index(r["source"])))
    scaling=records("scaling.csv")
    fig,axes=panels()
    for k,ax in zip((10,100,1000),axes):
        rows=[r for r in history if int(r["k"])==k]
        dual(ax,[NAMES[r["source"]]+"\n"+r["n"]+" dates" for r in rows],[float(r["scratch_seconds"]) for r in rows],
             [float(r["framework_seconds"]) for r in rows],["Scratch","Certified"])
        for off,p in [(-.18,"scratch"),(.18,"framework")]:
            med=np.array([float(r[p+"_seconds"]) for r in rows])
            low=np.array([float(r[p+"_min_seconds"]) for r in rows])
            high=np.array([float(r[p+"_max_seconds"]) for r in rows])
            ax.errorbar(np.arange(len(rows))+off,med,yerr=[med-low,high-med],fmt="none",ecolor="black",capsize=2)
        ax.set_title("k = {:,}".format(k)); ax.set_ylabel("Median seconds")
    axes[0].legend(frameon=False)
    page(pdf,fig,"Historical processing time","Spark delivery plus policy work. Workload dates and subset coverage are listed in the history table.")
    fig,axes=panels()
    cache={}
    for r,ax in zip([r for r in history if int(r["k"])==10],axes):
        path=r["file"]
        if path not in cache:cache[path]=load(ROOT/path)
        u=next(u for u in cache[path]["runs"] if u["source"]==r["source"])
        dates=[date(1970,1,1)+timedelta(days=d["batch"]) for d in u["batches"]]
        for policy,color in [("scratch",GRAY),("singletons",BLUE)]:
            vals=[np.cumsum([b["seconds"] for b in t["rows"]]) for t in u["trials"] if t["policy"]==policy]
            ax.plot(dates,np.median(vals,axis=0),color=color,label=policy)
        ax.set_title(NAMES[r["source"]]); ax.set_ylabel("Cumulative seconds"); ax.tick_params(axis="x",rotation=35)
        ax.xaxis.set_major_locator(matplotlib.dates.MonthLocator(bymonth=[1,7]))
        ax.xaxis.set_major_formatter(matplotlib.dates.DateFormatter("%Y-%m"))
    axes[0].legend(frameon=False)
    page(pdf,fig,"Cumulative processing time at k = 10","Pointwise median of the three cumulative trials. The two curves include identical observed Spark delivery.")
    fig,axes=panels()
    for s,ax in zip(NAMES,axes):
        rows=[r for r in history if r["source"]==s]
        ax.bar([r["k"] for r in rows],[float(r["post_init_avoidance"])*100 for r in rows],color=BLUE)
        ax.set_ylim(0,100); ax.set_title(NAMES[s]); ax.set_xlabel("k"); ax.set_ylabel("Ordinary updates skipped (%)")
    page(pdf,fig,"Mining searches avoided","Each denominator excludes the compulsory initialization. Exact percentages and counts are in history.csv.")
    for dim,filters,title in [("window",{"k":25,"batch_size":16},"Scaling the active window"),
                              ("k",{"window":4096,"batch_size":16},"Scaling the requested ranking"),
                              ("batch_size",{"window":4096,"k":25},"Sensitivity to incoming batch size")]:
        fig,axes=panels()
        for s,ax in zip(NAMES,axes):
            rows=sorted([r for r in scaling if r["source"]==s and all(int(r[f])==v for f,v in filters.items())],key=lambda r:int(r[dim]))
            for p,c in [("scratch",GRAY),("framework",BLUE)]:
                ax.plot([int(r[dim]) for r in rows],[float(r[p+"_local"]) for r in rows],"o-",color=c,label=p)
            ax.set_xscale("log"); ax.set_yscale("log"); ax.set_title(NAMES[s]); ax.set_xlabel(dim.replace("_"," ")); ax.set_ylabel("Local time (s)")
        axes[0].legend(frameon=False)
        page(pdf,fig,title,"Seven snapshots per configuration. Both axes use log scales. Shared delivery is excluded; totals are available in scaling.csv.")
    fig,axes=panels()
    for s,ax in zip(NAMES,axes):
        rows=[r for r in history if r["source"]==s]
        dual(ax,[r["k"] for r in rows],[float(r["scratch_peak_mib"]) for r in rows],
             [float(r["framework_peak_mib"]) for r in rows],["Scratch Python","Certified Python"])
        ax.plot(range(len(rows)),[float(r["jvm_peak_mib"]) for r in rows],"D--",color=ORANGE,label="Spark JVM")
        ax.set_title(NAMES[s]); ax.set_xlabel("k"); ax.set_ylabel("Peak working set (MiB)")
    axes[0].legend(frameon=False,fontsize=7)
    page(pdf,fig,"Memory by process","Python peaks are per worker. The shared Spark JVM peak accumulates within a session. Peaks need not coincide.")
    fig,ax=plt.subplots(figsize=(8,4))
    prior=load(Path("evaluation/certificate_capacity.json"))
    for cert,color in [("receipts",GRAY),("singletons",BLUE)]:
        ratios=[100,110,125,150,200,400]
        vals=[sum(median(sum(b["seconds"] for b in t["batches"]) for t in run["runs"]
                         if t["ratio"]==ratio and t["certificate"]==cert) for run in prior) for ratio in ratios]
        ax.plot(np.array(ratios)/100,vals,"o-",color=color,label=cert)
    ax.set_xlabel("Capacity / k"); ax.set_ylabel("Sum of median seconds"); ax.legend(frameon=False)
    page(pdf,fig,"Buffer capacity and certificate choice","Preserved 18-configuration TS sensitivity experiment. These timings use the historical TS engine.")
    ab=load(ROOT/"ablation.json")
    fig,axes=panels()
    for ax,(a,b,title) in zip(axes,[("receipts","singletons","Certificate"),("spark_tracking_receipts","receipts","Support tracker"),("singletons","expanded","Fixed and adaptive")]):
        def val(s,p):
            return median(sum(b["seconds"] for b in r["policies"][p]) for r in ab if r["source"]==s)
        labels={"receipts":"Receipt / bitsets","singletons":"Singleton / fixed","expanded":"Expanded adaptive","spark_tracking_receipts":"Spark joins"}
        dual(ax,list(NAMES.values()),[val(s,a) for s in NAMES],[val(s,b) for s in NAMES],[labels[a],labels[b]])
        ax.set_title(title); ax.set_ylabel("Evaluation seconds"); ax.legend(frameon=False,fontsize=7)
    page(pdf,fig,"Controlled ablations","Median held-out times. Adaptive calibration charges and the legacy selector are reported separately in ablation.csv.")
    fig,axes=panels()
    costs=records("ablation.csv")
    for s,ax in zip(NAMES,axes):
        policies=["singletons","legacy","expanded"]
        rows=[next(r for r in costs if r["source"]==s and r["policy"]==p) for p in policies]
        dual(ax,["Fixed","Legacy","Expanded"],[float(r["evaluation"]) for r in rows],
             [float(r["charged"]) for r in rows],["Evaluation","With calibration"])
        ax.set_title(NAMES[s]); ax.set_ylabel("Median seconds")
    axes[0].legend(frameon=False)
    page(pdf,fig,"Adaptive policy calibration cost","Includes shared calibration input once per policy and all local candidate probes for its own capacity menu.")
    fig,axes=panels()
    failure=load(Path("evaluation/certificate_failures.json"))
    for s,ax in zip(NAMES,axes):
        for L,color in [(1250,GRAY),(2000,BLUE),(4000,ORANGE)]:
            rows=[r for r in failure if r["source"]==s and r["capacity"]==L and r["step"]]
            ax.plot([r["step"] for r in rows],[r["margin"] for r in rows],"o-",color=color,label=str(L))
        ax.axhline(0,color="black",lw=.8); ax.set_title(NAMES[s]); ax.set_xlabel("Update"); ax.set_ylabel("Certificate margin (receipts)")
    axes[0].legend(title="Capacity",frameon=False)
    page(pdf,fig,"Certificate failures at k = 1,000","Preserved diagnostic windows. A positive margin certifies. Equality triggers refresh to protect ties.")
    fig,axes=panels()
    margins=records("historical_margins.csv")
    for s,ax in zip(NAMES,axes):
        rows=sorted((r for r in margins if r["source"]==s and r["decision"]=="refresh"),key=lambda r:int(r["k"]))
        x=np.arange(len(rows))
        zero=np.array([int(r["zero_margin"]) for r in rows])
        negative=np.array([int(r["negative_margin"]) for r in rows])
        missing=np.array([int(r["unavailable"]) for r in rows])
        ax.bar(x,negative,color=ORANGE,label="Negative margin")
        ax.bar(x,zero,bottom=negative,color=GRAY,label="Zero margin")
        ax.bar(x,missing,bottom=negative+zero,color=BLUE,label="Fewer than k tracked")
        ax.set_xticks(x,[r["k"] for r in rows]); ax.set_xlabel("k")
        ax.set_title(NAMES[s]); ax.set_ylabel("Required ordinary refreshes")
    axes[0].legend(frameon=False,fontsize=7)
    page(pdf,fig,"Why the historical certificate required refresh","Compulsory initialization is excluded. Complete per-date margins and arrival and expiry counts remain in the raw runs.")
    papers=load(ROOT/"comparison.json")
    fig,ax=plt.subplots(figsize=(11,4)); ax.axis("off")
    table=[]
    for p in papers:
        h=p["htk_same_window"]; u=p["cumulative_average_utility"]; c=p["cumulative_closed"]["mc_icfim"]; a=p["static_frequent_itemsets"]
        last=c["last"] or {}
        table.append([p["dataset"],"{:.2f} / {:.2f}".format(h["scratch"]["seconds"],h["singletons"]["seconds"]),
                      "{}/{}".format(u["exact"],u["snapshots"]),
                      "{:.2f}% ({} snapshots)".format(last["coverage"],c["snapshots"]) if last else "n/a",
                      ", ".join(str(v["false_positive"]+v["false_negative"]) for v in a)])
    t=ax.table(cellText=table,colLabels=["Dataset","HTK s\nscratch / certified","PIHAUPA\nexact snapshots","MC-ICFIM\nlast coverage","aETL\nFP + FN"],loc="center",cellLoc="center")
    t.auto_set_font_size(False); t.set_fontsize(9); t.scale(1,2.5)
    page(pdf,fig,"Four papers on their native objectives","HTK uses rolling top-k at k=10. Utility and closed mining are cumulative. aETL uses static support thresholds; see comparison.json for coverage.")


if __name__=="__main__":
    with PdfPages(ROOT/"figures.pdf") as pdf:
        draw(pdf)
