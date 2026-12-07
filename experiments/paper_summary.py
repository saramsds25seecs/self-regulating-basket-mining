"""Combine same-window HTK timings with each paper's native reference metrics."""
import argparse
import json
from collections import Counter
from pathlib import Path
from statistics import median

NAMES={"online_retail":"Online Retail II","bakery":"French Bakery","square":"Square POS"}


def consolidate(replay, papers):
    results=[]
    for run in replay["runs"]:
        source=NAMES[run["source"]]
        native=papers["datasets"][source]
        direct={}
        for policy in ("scratch","singletons"):
            trials=[t for t in run["trials"] if t["policy"]==policy]
            direct[policy]=dict(exact=all(t["exact"] for t in trials),
                                seconds=median(sum(b["seconds"] for b in t["rows"]) for t in trials),
                                searches=sum(b["decision"]=="refresh" for b in trials[0]["rows"]))
        utility=native["pihaupa"]["rows"]
        closed={}
        for label,record in native.items():
            if label.startswith("mc_icfim"):
                rows=record["rows"]
                closed[label]=dict(support=record["support"],snapshots=len(rows),last=rows[-1] if rows else None,
                                   seconds=sum(row["seconds"] for row in rows),
                                   reference_seconds=sum(row["reference_seconds"] for row in rows),
                                   stopped_on=record.get("stopped_on"),reason=record.get("reason"))
        results.append(dict(dataset=source,window_batches=len(run["batches"]),htk_same_window=direct,
                            cumulative_average_utility=dict(snapshots=len(utility),exact=sum(x["matches"] for x in utility),
                            actions=dict(Counter(x["action"] for x in utility)),
                            seconds=sum(x["seconds"] for x in utility),reference_seconds=sum(x["reference_seconds"] for x in utility)),
                            cumulative_closed=closed,static_frequent_itemsets=native["aetl"]))
    return results


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--replay",type=Path,required=True)
    p.add_argument("--papers",type=Path,default=Path("evaluation/papers.json"))
    p.add_argument("--output",type=Path,required=True)
    args=p.parse_args()
    if args.output.exists():
        p.error("Choose a fresh output file")
    results=consolidate(json.loads(args.replay.read_text()),json.loads(args.papers.read_text()))
    args.output.parent.mkdir(parents=True,exist_ok=True)
    args.output.write_text(json.dumps(results,indent=2)+"\n",encoding="utf8",newline="\n")
