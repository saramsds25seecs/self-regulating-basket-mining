"""Build the measured results report from the completed serial experiments."""
import csv
import json
from pathlib import Path
from statistics import median

ROOT=Path("evaluation/final_runs")
NAMES={"online_retail":"Online Retail II","bakery":"French Bakery","square":"Square POS"}


def table(name):
    with (ROOT/"tables"/name).open() as f:
        return list(csv.DictReader(f))


def read(path):
    return json.loads(path.read_text(encoding="utf8"))


def render():
    h=sorted(table("history.csv"),key=lambda r:(int(r["k"]),list(NAMES).index(r["source"])))
    assert len(h)==9 and len({(r["k"],r["source"]) for r in h})==9
    lines=["# Comprehensive evaluation", "",
           "The direct comparison uses the same BSN HTK miner, cleaned baskets and calendar bounds. The framework tracks ceil(1.25k) candidates and uses the strict singleton certificate. Each timing below is a median over three serial trials with rotating policy order. The batch end-to-end measure includes Spark delivery. Shared startup, preparation and independent reference audits are itemized separately in the raw reports.", "",
           "## Historical daily replay", "",
           "| Dataset | k | Dates | Searches avoided after initialization | Scratch s | Framework s | Speedup | Time reduction |",
           "|---|---:|---:|---:|---:|---:|---:|---:|"]
    for r in h:
        lines.append("| {} | {} | {} | {} / {} ({:.1%}) | {:.2f} | {:.2f} | {:.3f}× | {:.1%} |".format(
            NAMES[r["source"]],r["k"],r["n"],r["skips"],int(r["n"])-1,float(r["post_init_avoidance"]),
            float(r["scratch_seconds"]),float(r["framework_seconds"]),float(r["speedup"]),float(r["reduction"])))
    for k in (10,100,1000):
        group=[r for r in h if int(r["k"])==k]
        scratch=sum(float(r["scratch_seconds"]) for r in group)
        fixed=sum(float(r["framework_seconds"]) for r in group)
        skipped=sum(int(r["skips"]) for r in group)
        total=sum(int(r["n"])-1 for r in group)
        lines.extend(["",f"At k={k:,}, the framework avoided {skipped:,} of {total:,} ordinary searches. "
                     f"The sums of dataset median times were {scratch:.2f} s for scratch and {fixed:.2f} s for the framework."])
    lines.extend(["","Square at k=1,000 refreshed on all dates. Its certified median was lower, but scratch and certified trial ranges overlapped. The difference cannot be attributed to avoiding searches."])
    lines.extend(["","### Coverage and correctness",""])
    for r in h:
        lines.append("- {} at k={} covered {} through {} ({} of {} trading dates). {} distinct Spark audits passed.".format(
            NAMES[r["source"]],r["k"],r["first"],r["last"],r["n"],r["calendar_days"],r["audited"]))
    assert all(r["exact"]=="True" for r in h)
    lines+=["","All timed scratch and framework trials agreed on canonical itemset/support fingerprints at every reported date. An initial full search occurs on the first date of every sequence. Subset selection, when applicable, follows the predeclared 30-minute projection for all six local passes. [High-k preflight decisions](preflight/selection.json).", "",
            "### Policy work and memory", "",
            "| Dataset | k | Delivery s | Scratch local s | Framework local s | Framework mining s | Tracking s | Rebuild ms | Python peak MiB, scratch / fixed | Shared JVM peak MiB |",
            "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|"]
    for r in h:
        lines.append("| {} | {} | {:.2f} | {:.2f} | {:.2f} | {:.2f} | {:.3f} | {:.2f} | {:.0f} / {:.0f} | {:.0f} |".format(
            NAMES[r["source"]],r["k"],float(r["scratch_delivery"]),float(r["scratch_local"]),float(r["framework_local"]),
            float(r["framework_mining"]),float(r["framework_tracking"]),1000*float(r["framework_rebuild"]),
            float(r["scratch_peak_mib"]),float(r["framework_peak_mib"]),float(r["jvm_peak_mib"])))
    lines+=["","[Historical measurements](tables/history.csv) give min/max trial times, initialization cost, ordinary-update local and end-to-end time, steady-update p95 latency, ranges of margins, certificate overhead, setup and harness wall time. RSS is a per-worker OS high-water mark. JVM peaks include local Spark execution and audits. The peaks need not coincide. Delivery was measured once and charged equally to each policy. A refresh may mine to rank L+1 and can cost more than a scratch search through k.", "",
            "## Scalability","",
            "All supported cases use seven snapshots with one variable changed at a time. The center is window 4,096, k=25, batch=16. The 65,536-receipt Online Retail II case exceeds its 40,077 eligible receipts. [All scaling results](tables/scaling.csv).","",
            "| Dataset | Supported cases | Framework faster, end-to-end | Lowest speedup | Highest speedup |","|---|---:|---:|---:|---:|"]
    sc=table("scaling.csv")
    assert len(sc)==35
    for s in NAMES:
        speeds=[float(r["speedup"]) for r in sc if r["source"]==s]
        lines.append(f"| {NAMES[s]} | {len(speeds)} | {sum(x>1 for x in speeds)} | {min(speeds):.3f}× | {max(speeds):.3f}× |")
    lines += ["","| Dataset | Case | Scratch local s | Framework local s | Skips of six |",
              "|---|---|---:|---:|---:|"]
    for s in NAMES:
        rows=[r for r in sc if r["source"]==s]
        largest=max((r for r in rows if r["k"]=="25" and r["batch_size"]=="16"),key=lambda r:int(r["window"]))
        for label,r in [(f"Window {int(largest['window']):,}",largest),
                        ("k = 1,000",next(r for r in rows if r["k"]=="1000")),
                        ("Arrival batch 1,024",next(r for r in rows if r["batch_size"]=="1024"))]:
            lines.append(f"| {NAMES[s]} | {label} | {float(r['scratch_local']):.4f} | {float(r['framework_local']):.4f} | {r['skips']} |")
    lines+=["","## Ablation at k=10","",
            "Each held-out sequence has 1,024 active receipts and six updates of 16 receipts. Fixed policies use L=13. The original Spark joins and the in-memory tracker both use the receipt certificate for their direct tracker comparison. Adaptive policies use the singleton certificate and their respective capacity menus. Each adaptive policy is charged once for acquiring its calibration input and all local exploration for its own menu. A single seven-step evaluation offers little time to amortize calibration.","",
            "| Dataset | Policy | Searches avoided (of 6) | Evaluation s | Calibration s | Charged total s |","|---|---|---:|---:|---:|---:|"]
    for r in table("ablation.csv"):
        lines.append("| {} | {} | {:g} | {:.3f} | {:.3f} | {:.3f} |".format(NAMES[r["source"]],r["policy"],float(r["skips"]),float(r["evaluation"]),float(r["calibration"]),float(r["charged"])))
    lines+=["","## Paper-native comparisons","",
            "HTK-Miner supplies the equivalent rolling top-k comparison above. PIHAUPA maintains average-utility patterns on cumulative weighted history. MC-ICFIM estimates closed frequent patterns on cumulative history and is compared with fresh closed mining. aETL estimates support bounds for frequent patterns on static presence baskets. Their candidate sets and utility/support thresholds differ. No cross-objective speedup is computed.","",
            "| Dataset | PIHAUPA exact snapshots | MC-ICFIM final coverage at primary support | aETL support and FP/FN |","|---|---:|---:|---|"]
    for p in read(ROOT/"comparison.json"):
        util=p["cumulative_average_utility"]
        mc=p["cumulative_closed"]["mc_icfim"]
        last=mc["last"]
        coverage=f"{last['coverage']:.4g}%" if last else "no completed snapshot"
        at=", ".join(f"{a['support']:.1%}: {a['false_positive']}/{a['false_negative']}" for a in p["static_frequent_itemsets"])
        lines.append(f"| {p['dataset']} | {util['exact']}/{util['snapshots']} | {coverage} ({mc['snapshots']} snapshots) | {at} |")
    lines+=["","Online Retail's primary closed-mining run retains its stop date and guard reason alongside the higher-support run. Native reference runtimes, support errors, rescans, data passes, candidates counted and invalid aETL bounds are available in [the consolidated metrics](comparison.json) and [raw paper runs](papers.json). The frozen notebooks retain their original worked examples and plots.","",
            "## Figures and reproducibility","",
            "The [vector figure set](figures.pdf) covers historical time, cumulative time, search avoidance, the three scaling axes, memory, retained capacity, ablations, native paper results and failure margins. Capacity sensitivity and high-k margin diagnostics use the preserved TS pilot evidence, identified on their panels. Every final history or scaling file contains raw per-batch timing, exactness fingerprints, margins, decisions and eligibility-window metadata.", "",
            "From the repository root, run `python -m experiments.comprehensive_tables`, `python -m experiments.comprehensive_figures` with matplotlib installed, and `python -m experiments.comprehensive_report`. See the [execution protocol](../../docs/comprehensive-evaluation.md) for selection rules and [baseline methodology](../../docs/final-evaluation.md) for timing boundaries."]
    return "\n".join(lines)+"\n"


if __name__=="__main__":
    (ROOT/"results.md").write_text(render(),encoding="utf8",newline="\n")
