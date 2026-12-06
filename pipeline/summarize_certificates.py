"""Write comparable pilot totals using the median trial within each configuration."""
import json
from collections import defaultdict
from pathlib import Path
from statistics import median

ROOT = Path("evaluation")
TIMES = ("seconds", "mining_seconds", "tracking_seconds", "rebuild_seconds", "certificate_seconds")


def metrics(run):
    rows = run["batches"]
    assert len(rows) == 7 and all(row["exact"] for row in rows)
    return dict(searches=sum(row["decision"] == "refresh" for row in rows),
                **{key: sum(row.get(key, 0) for row in rows) for key in TIMES})


def summarize(records):
    groups = defaultdict(list)
    for rec in records:
        for run in rec["runs"]:
            key = (rec["source"], rec["window"], rec["k"], run["certificate"], run["ratio"])
            groups[key].append(metrics(run))
    results = {}
    for key, trials in groups.items():
        assert len({r["searches"] for r in trials}) == 1
        results[key] = {m: median(row[m] for row in trials) for m in trials[0]}
    return groups, results


def validate(records, prior):
    earlier = {(x["source"], x["window"], x["k"]): x for x in prior}
    assert len(records) == len(earlier) == 18
    assert {(x["source"], x["window"], x["k"]) for x in records} == earlier.keys()
    for rec in records:
        key = rec["source"], rec["window"], rec["k"]
        original = earlier[key]
        assert rec["dates"] == original["held_out_dates"]
        expected = original["policies"]["certified_fixed"]
        pairs = {(cert, ratio) for cert in ("receipts", "singletons")
                 for ratio in (100,110,125,150,200,400)} | {("scratch", None)}
        repeats = 3 if key in {("online_retail",4096,25), ("bakery",8192,1000)} else 1
        runs = rec["runs"]
        assert len(runs) == repeats * len(pairs)
        for trial in range(repeats):
            assert {(x["certificate"], x["ratio"]) for x in runs if x["trial"] == trial} == pairs
        for run in runs:
            rows = run["batches"]
            assert [r["patterns"] for r in rows] == [r["patterns"] for r in expected]
            if run["certificate"] == "receipts" and run["ratio"] == 200:
                assert [r["decision"] for r in rows] == [r["decision"] for r in expected]


def table(results, predicate):
    lines = ["| Certificate | L/k | Searches | Skips | Total s | Mining s | Tracking ms | Rebuild ms | Certificate ms |",
             "|---|---:|---:|---:|---:|---:|---:|---:|---:|"]
    for cert in ("scratch", "receipts", "singletons"):
        for ratio in ([None] if cert=="scratch" else [100,110,125,150,200,400]):
            rows = [v for (s,w,k,c,r),v in results.items() if c==cert and r==ratio and predicate(s,w,k)]
            n = int(sum(v["searches"] for v in rows))
            totals = [sum(v[t] for v in rows) for t in TIMES]
            cells = [cert, str(ratio/100) if ratio else "—", str(n), str(len(rows)*7-n)]
            cells += [f"{x:.3f}" for x in totals[:2]] + [f"{1000*x:.3f}" for x in totals[2:]]
            lines.append("| " + " | ".join(cells) + " |")
    return lines


def report(records):
    groups, results = summarize(records)
    lines = ["# Certificate and fixed-capacity pilots", "",
             "The 18 configurations use the same held-out windows, HTK search engine, cleaned receipts and top-k tie rule as the in-memory pilot. Every run includes the initial refresh and six updates of 16 receipts. L is rounded up to the next integer. For the certificate ablation, compare the two rows with L/k = 2. The other rows measure capacity sensitivity. Each policy receives the same measured Spark delivery cost. Total time includes delivery and local work. Mining includes the search through rank L+1. Tracking includes the certificate timer. Rebuild measures adoption of HTK counts. Session startup, shared staging and reference verification are excluded.", "",
             "Each timing is a sum of within-configuration medians. Online Retail II at window 4,096 and k=25 and French Bakery at window 8,192 and k=1,000 have three trials. Other settings have one. Delivery is shared across timing repeats. Certificate and capacity order is shuffled with a fixed seed within each trial. Scratch runs first. Raw per-batch times, decisions and exactness checks are in [the saved results](certificate_capacity.json).", "",
             "## All 18 configurations", "", *table(results, lambda s,w,k:True), "",
             "## The three configurations with k = 1,000", "", *table(results, lambda s,w,k:k==1000), "",
             "## Per-dataset results at k = 1,000", "",
             "| Dataset | Certificate | L/k | Full searches | Total s | Median trial mining s |",
             "|---|---|---:|---:|---:|---:|"]
    for (source,window,k,cert,ratio),v in sorted(results.items()):
        if k==1000:
            lines.append(f"| {source} | {cert} | {ratio/100 if ratio else '—'} | {v['searches']} | {v['seconds']:.3f} | {v['mining_seconds']:.3f} |")
    lines.extend(["", "## Timing repeatability at L = 2k", "",
                  "| Dataset | k | Certificate | Total seconds, trial order |", "|---|---:|---|---|"])
    for (s,w,k,c,r), trials in sorted(groups.items()):
        if len(trials)>1 and r in (None,200):
            values = ", ".join(f"{v['seconds']:.3f}" for v in trials)
            lines.append(f"| {s} | {k} | {c} | {values} |")
    return "\n".join(lines)+"\n"


if __name__ == "__main__":
    records = json.loads((ROOT/"certificate_capacity.json").read_text())
    validate(records, json.loads((ROOT/"local_htk_pilot.json").read_text()))
    (ROOT/"certificate_capacity_tables.md").write_text(report(records), encoding="utf-8", newline="\n")
