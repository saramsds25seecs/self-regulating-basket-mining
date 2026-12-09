"""Choose full history or the registered 120-date subset using timed mature windows."""
import json
from pathlib import Path
import subprocess
import sys

ROOT=Path("evaluation/final_runs")
PREFLIGHT=ROOT/"preflight"
LIMIT_SECONDS=1800


def invoke(mode,source,output,*options):
    subprocess.run([sys.executable,"-m","experiments.final_replay",mode,"--source",source,
                    "--k","1000","--output",str(output),*options],check=True)


def main():
    PREFLIGHT.mkdir(parents=True,exist_ok=True)
    decisions=[]
    for source in ("online_retail","bakery","square"):
        probe=PREFLIGHT/(source+".json")
        if not probe.exists():
            invoke("subset",source,probe,"--days","21","--repeats","1")
        run=json.loads(probe.read_text())["runs"][0]
        mean_cost=sum(sum(b["local"] for b in t["rows"][1:])/20 for t in run["trials"])
        projected=3*mean_cost*run["trading_days"]
        mode="history" if projected<=LIMIT_SECONDS else "subset"
        decisions.append(dict(source=source,projected_local_seconds=projected,mode=mode,
                              budget_seconds=LIMIT_SECONDS,first_mature_dates=120))
        (PREFLIGHT/"selection.json").write_text(json.dumps(decisions,indent=2)+"\n",newline="\n")
        output=ROOT/("high1000_"+source+".json")
        if not output.exists():
            invoke(mode,source,output,"--days","120","--sample-audit")
        print(source,mode,round(projected),"projected local seconds",flush=True)


if __name__=="__main__":
    main()
