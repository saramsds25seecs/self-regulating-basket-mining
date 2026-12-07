# self-regulating-basket-mining
Big Data Analytics semester project that reimplements four published basket-mining methods and builds a Hadoop/Spark pipeline to test whether we can skip full re-mining when new transactions arrive, while still returning the exact top-k itemsets and reducing processing time.

The primary framework uses HTK-Miner in BSN mode, a fixed buffer of ceil(1.25k) patterns by default, and a cumulative singleton certificate. Spark cleans the source records, constructs complete baskets and supplies chronological transactions. The driver maintains exact support using arrival and expiry bitsets.

## Reproduce the project

The validation used Python 3.12, Java 17, Spark 3.5.3 and a local Spark master. Run commands from the repository root. Linux or WSL supports local Hadoop filesystem writes without Windows native Hadoop binaries.

```sh
python -m venv .venv
. .venv/bin/activate
python -m pip install -r requirements.txt
export PYSPARK_SUBMIT_ARGS='--master local[2] --conf spark.sql.shuffle.partitions=2 --conf spark.sql.adaptive.enabled=false pyspark-shell'
python -m pipeline.preprocess
python -m checks.regression
```

Preprocessing verifies source receipt totals and notebook sample baskets before installing the prepared Parquet directory. Install `requirements-notebooks.txt` to run the original notebooks.

## Repository map

| Location | Contents |
|---|---|
| `pipeline/` | Spark preprocessing, fixed HTK framework, support trackers, historical policies and streaming replay |
| `miners/` | Importable implementations corresponding to the four papers |
| `experiments/` | Reproducible experiment entry points, including earlier Spark and HTK comparisons |
| `checks/` | Exhaustive, Spark and independent retail correctness checks |
| `evaluation/` | Saved measurements, proofs and experiment reports |
| `datasets/` | Three original archives, exploration notebook and figures |
| `papers/`, `reimplementations/` | Baseline papers, worked notebooks, saved plots and validation notes |

Historical runners are available as `python -m experiments.<module>`. Use fresh output paths for reruns. Published evidence stays under its original filenames. Scratch HTK supplies the direct timing comparison. Spark FP-Growth supplies independent correctness checks.

See the [final evaluation protocol](docs/final-evaluation.md) for commands, measurement boundaries, workloads and resource estimates.
