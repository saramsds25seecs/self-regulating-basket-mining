"""Summarize adaptive trials and charge each policy for its own calibration."""
import json
from pathlib import Path
from statistics import median

ROOT = Path("evaluation")


def report(results):
    lines = ["# Adaptive capacity pilot at k = 1,000", "",
             "All policies used the same delivered 8,192-receipt window, one initialization and six updates of 16 receipts per dataset. Both fixed baselines used L=2k. Each dataset used its earliest calibration slice and the first complete evaluation slice starting on a later date. All evaluation dates precede the earlier sensitivity pilot's tail. The scratch reference verified exact itemsets and supports at every step. The legacy singleton row changes only the certificate of the existing selector.", "",
             "Calibration ran once per dataset. Each evaluation trial started from fresh state and that same calibration profile. Three trials used shuffled policy order. Evaluation seconds include Spark batch delivery, charged equally, and all local work. Exploration seconds sum local costs of all candidate calibration replays including initialization. Calibration input seconds measure Spark preparation and delivery once for each adaptive policy. The charged total is evaluation median plus exploration plus calibration input. Reference audits, session startup and shared evaluation staging are excluded. Exploration is the computational part of calibration, so it is charged once. There is no forced online exploration. The same calibration probes were physically shared where possible and are charged separately to each policy as if run alone.", "",
             "| Dataset | Calibration dates | Evaluation dates | Previous tail begins |",
             "|---|---|---|---|"]
    for config in results:
        early, later = config["calibration_dates"], config["evaluation_dates"]
        lines.append(f"| {config['source']} | {early['first_date']} to {early['last_date']} | {later['first_date']} to {later['last_date']} | {config['previous_tail_start']} |")
    lines += ["","| Dataset | Policy | Full searches per trial | L used | Evaluation s, median [min, max] | Exploration s | Calibration input s | Charged total s |",
              "|---|---|---|---|---:|---:|---:|---:|"]
    for config in results:
        for policy in ("scratch","fixed_receipts","fixed_singletons","legacy_receipts","legacy_singletons","proposed_singletons"):
            trials = [t["batches"] for t in config["trials"] if t["policy"]==policy]
            assert len(trials)==3 and all(len(rows)==7 and all(b["exact"] for b in rows) for rows in trials)
            times = [sum(b["seconds"] for b in rows) for rows in trials]
            searches = [sum(b["decision"]=="refresh" for b in rows) for rows in trials]
            sizes = sorted({b["capacity"] for rows in trials for b in rows if b["capacity"]})
            exploration = input_seconds = 0
            if policy.startswith(("legacy", "proposed")):
                profile = config["calibration"][policy.split("_")[-1]]
                probes = list(profile) if policy.startswith("proposed") else ["2000","4000"]
                exploration = sum(b["local_seconds"] for s in probes for b in profile[s])
                input_seconds = config["exploration_input_seconds"]
            lines.append(f"| {config['source']} | {policy} | {', '.join(map(str, searches))} | {', '.join(map(str, sizes)) or '—'} | {median(times):.3f} [{min(times):.3f}, {max(times):.3f}] | {exploration:.3f} | {input_seconds:.3f} | {median(times)+exploration+input_seconds:.3f} |")
    lines.extend(["", "## Interpretation", "",
                  "Online Retail II supported all six skips with either singleton selector and with fixed L=2k. The six-size selector chose L=1,500, reducing the cost of its one refresh. Its upfront exploration was too expensive to recover within seven batches. Fixed singleton had the lowest charged total here.",
                  "", "French Bakery still required every refresh. Choosing L=k brought the running time close to scratch. On the new Square slice, fixed L=2k skipped two searches, while the proposed L=1,100 skipped none. The smaller buffer still ran faster than fixed L=2k. Scratch had the lowest median on both datasets. These short runs demonstrate the value of a minimal buffer and motivate measuring scratch as a possible fallback. They provide little evidence about responding to prolonged workload changes."])
    return "\n".join(lines)+"\n"


if __name__ == "__main__":
    data = json.loads((ROOT/"adaptive_capacity.json").read_text())
    assert len(data)==3
    (ROOT/"adaptive_capacity_results.md").write_text(report(data),encoding="utf-8",newline="\n")
