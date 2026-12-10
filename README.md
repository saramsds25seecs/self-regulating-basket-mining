# Can frequent itemset mining become self-regulating?

I wanted to find out whether a retailer has to repeat a complete mining search every time its transaction window changes. A basket is one receipt represented as a set of products. An itemset's support is the number of baskets that contain it. The top-k query returns the most frequent sets, including every pattern tied at kth place. A new day's sales can change the ranking, and older receipts expiring from the window can change it again.

I use HTK-Miner for the full search. The project investigates when another search is necessary. Spark cleans transaction lines, builds complete baskets and delivers them in date order. The framework keeps the top L candidates from the last full search in a fixed buffer, with L = ceil(1.25k) by default. It adds support from new receipts and subtracts support from expiring receipts using bitsets. It skips mining only when **B₀ + M < θ**.

- **B₀** is the support of the first excluded pattern at the last refresh, or zero if there were no positive-support outsiders.
- **M** is the largest singleton count across all receipts admitted since that refresh.
- **θ** is the current kth-highest exact support among the tracked candidates.

Any pattern can gain support only in receipts containing each of its products. Its growth is therefore at most M, and expiry can only reduce its support. If the bound is strictly below θ, an outsider cannot enter or tie. Otherwise a complete HTK search refreshes the candidates and the bound. [Certificate proof](evaluation/singleton_certificate.md)

## Sources and related work

| Dataset | Source | Raw lines | Eligible receipts | Products | Trading dates |
|---|---|---:|---:|---:|---:|
| Online Retail II | [UCI online retail invoices](https://doi.org/10.24432/C5CG6D) | 1,067,371 | 40,077 | 4,916 | 604 |
| French Bakery | [Kaggle single-bakery tickets](https://www.kaggle.com/datasets/matthieugimbert/french-bakery-daily-sales) | 234,005 | 135,685 | 147 | 600 |
| Synthetic Square POS | [Bundled multistore synthetic records](datasets/README.md) | 970,838 | 576,242 | 67 | 729 |

Online Retail has the fewest receipts but a median of 15 products per basket. Bakery and Square have a median of one. I used all three for chronological replay and retained their different arrival volumes and basket distributions. The three source ZIP files are in `datasets/`. [Cleaning rules and exploratory plots](datasets/README.md)

- Malliaridis and Ougiaroglou (2026), [Efficient techniques for retrieving top-K frequent itemsets](https://doi.org/10.1016/j.eswa.2026.131250), *Expert Systems with Applications*, 311, 131250. HTK-Miner and HTK-negFIN supply exact ranking methods. Scratch BSN HTK is the direct comparison.
- Kim, Park, Park, Kim, Park, Cho and Yun (2026), [Intelligent average utility pattern analysis using pre-large concept in dynamic stream data](https://doi.org/10.1186/s40537-025-01352-x), *Journal of Big Data*, 13, 13. PIHAUPA illustrates how retaining near-threshold patterns can postpone rescans.
- Al-Zeiadi and Al-Maqaleh (2025), [Incremental closed frequent itemsets mining-based approach using maximal candidates](https://doi.org/10.1109/ACCESS.2025.3543755), *IEEE Access*, 13, 34023–34037. MC-ICFIM shows the trade-off between compact summaries, estimated supports and repeated exact work.
- Tayou Djamegni, Ndemaze, Kenmogne, Kouassi, Fountsop, Tetakouchom and Fotso (2025), [Support estimation in frequent itemsets mining on Enriched Two Level Tree](https://doi.org/10.1016/j.is.2025.102559), *Information Systems*, 133, 102559. aETL-Miner illustrates how support bounds can screen candidates.

PIHAUPA publishes utility patterns, MC-ICFIM estimates closed frequent patterns, and aETL evaluates threshold frequent sets and support bounds. I evaluated each against a reference for its own output. Spark FP-Growth was an independent audit for the rolling top-k query. [Original papers](papers/README.md) · [Notebook validation](reimplementations/validation.md)

## What the replay showed

I first tested a Spark-based tracker and a bound that credited every admitted receipt to every outsider. Even when the certificate skipped searches, the Spark joins and state rebuild could cost more than the saved mining time. I moved support updates to local bitsets, reused exact counts from each HTK refresh and tightened the growth bound using singleton counts. I then compared several buffer sizes and used a modest fixed buffer for the final replay. [Saved sensitivity and profiling results](evaluation/)

The framework agreed with scratch HTK on itemsets and exact supports over all 5,799 dataset-and-k windows, with three serial trials. Spark FP-Growth independently verified 36 selected windows. Each number below is a median over three trials and includes common Spark delivery. Skips are counted after the initial search.

| Dataset | k | Scratch HTK | Fixed singleton | Ordinary searches skipped |
|---|---:|---:|---:|---:|
| Online Retail II | 10 | 87.38 s | 69.59 s | 404 / 603 |
| French Bakery | 10 | 58.64 s | 54.64 s | 238 / 599 |
| Square POS | 10 | 147.48 s | 124.31 s | 613 / 728 |
| Online Retail II | 100 | 73.69 s | 68.06 s | 239 / 603 |
| French Bakery | 100 | 56.25 s | 57.06 s | 2 / 599 |
| Square POS | 100 | 153.40 s | 155.21 s | 1 / 728 |
| Online Retail II | 1,000 | 110.49 s | 129.26 s | 10 / 603 |
| French Bakery | 1,000 | 82.35 s | 97.11 s | 0 / 599 |
| Square POS | 1,000 | 464.05 s | 420.16 s | 0 / 728 |

At k=10 I avoided **1,255 of 1,930 ordinary searches**. The sum of dataset median end-to-end times fell **15.3%**. After removing common delivery, the sum of median local times fell from 61.70 to 16.73 seconds. At k=1,000, Retail and Bakery became slower. Square's certified median was lower despite zero skips and overlapping trial ranges, so that difference cannot be attributed to selective mining.

![Median historical runtime by dataset and requested ranking](figures/historical-runtime.png)

*Median end-to-end time. Whiskers show the range across the three trials.*

![Post-initialization searches skipped by dataset and rank](figures/search-avoidance.png)

*Percentage of ordinary dates where the singleton certificate permitted a skip.*

Larger windows favored the framework when updates were small. At the largest supported windows the framework skipped all six ordinary searches. With 1,024 incoming receipts, it skipped none in any dataset. Both adaptive policies cost more than fixed once calibration was included. Peak Python memory differed by at most about 3.1 MiB in the historical comparisons. The JVM was measured separately. [Full results and raw measurements](evaluation/final_runs/results.md) · [Vector figures](evaluation/final_runs/figures.pdf)

## Reproduce

Run from the repository root with Python 3.12 and Java 17. Spark 3.5.3 is pinned. Linux or WSL can write local Hadoop files without Windows native Hadoop binaries. Keep measured runs serial.

```sh
python -m venv .venv
. .venv/bin/activate
python -m pip install -r requirements.txt
export PYSPARK_SUBMIT_ARGS='--master local[2] --conf spark.sql.shuffle.partitions=2 --conf spark.sql.adaptive.enabled=false pyspark-shell'
python -m pipeline.preprocess
python -m checks.regression
python -m experiments.final_replay pilot --output runs/pilot.json
python -m experiments.final_replay history --sample-audit --output runs/history10.json
python -m experiments.final_replay history --k 100 --sample-audit --output runs/history100.json
python -m experiments.final_replay scale --days 7 --output runs/scaling.json
python -m experiments.final_ablation --repeats 3 --output runs/ablation.json
python -m experiments.compare_papers --updates 7 --output runs/papers.json
```

Preprocessing reads the supplied archives from `datasets/`, checks the receipt totals and sample baskets, and writes `prepared/`. Add `--source` to restrict replay to a dataset and `--capacity` to override the default buffer. The high-k preflight is `python -m experiments.high_k_history`. It uses the published result directory, so run it in a separate reproduction checkout if repeating the final run. The same guidance applies when writing fresh results to the published paths.

For the four reimplementations, install `requirements-notebooks.txt` and open the notebooks in `reimplementations/`. They include the worked examples, parameters, plots and original observations. To render the final saved tables and graphs from the repository root, run:

```sh
python -m experiments.comprehensive_tables
python -m pip install matplotlib
python -m experiments.comprehensive_figures
python -m experiments.comprehensive_report
```

These rendering commands use the raw runs in `evaluation/final_runs/`. The saved results record the full experimental matrix, timing boundaries and verification rules. [Evaluation results](evaluation/final_runs/results.md)

- `pipeline/` holds Spark preparation, the certified framework and the earlier Structured Streaming demonstration.
- `miners/`, `papers/` and `reimplementations/` hold the reusable algorithms, sources and notebooks.
- `checks/` and `experiments/` hold regression checks and evaluation runners.
- `evaluation/` contains measurements, proofs and final figures.
