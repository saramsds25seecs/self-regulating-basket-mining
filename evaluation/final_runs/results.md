# Comprehensive evaluation

The direct comparison uses the same BSN HTK miner, cleaned baskets and calendar bounds. The framework tracks ceil(1.25k) candidates and uses the strict singleton certificate. Each timing below is a median over three serial trials with rotating policy order. The batch end-to-end measure includes Spark delivery. Shared startup, preparation and independent reference audits are itemized separately in the raw reports.

## Historical daily replay

| Dataset | k | Dates | Searches avoided after initialization | Scratch s | Framework s | Speedup | Time reduction |
|---|---:|---:|---:|---:|---:|---:|---:|
| Online Retail II | 10 | 604 | 404 / 603 (67.0%) | 87.38 | 69.59 | 1.256× | 20.4% |
| French Bakery | 10 | 600 | 238 / 599 (39.7%) | 58.64 | 54.64 | 1.073× | 6.8% |
| Square POS | 10 | 729 | 613 / 728 (84.2%) | 147.48 | 124.31 | 1.186× | 15.7% |
| Online Retail II | 100 | 604 | 239 / 603 (39.6%) | 73.69 | 68.06 | 1.083× | 7.6% |
| French Bakery | 100 | 600 | 2 / 599 (0.3%) | 56.25 | 57.06 | 0.986× | -1.4% |
| Square POS | 100 | 729 | 1 / 728 (0.1%) | 153.40 | 155.21 | 0.988× | -1.2% |
| Online Retail II | 1000 | 604 | 10 / 603 (1.7%) | 110.49 | 129.26 | 0.855× | -17.0% |
| French Bakery | 1000 | 600 | 0 / 599 (0.0%) | 82.35 | 97.11 | 0.848× | -17.9% |
| Square POS | 1000 | 729 | 0 / 728 (0.0%) | 464.05 | 420.16 | 1.104× | 9.5% |

At k=10, the framework avoided 1,255 of 1,930 ordinary searches. The sums of dataset median times were 293.51 s for scratch and 248.54 s for the framework.

At k=100, the framework avoided 242 of 1,930 ordinary searches. The sums of dataset median times were 283.34 s for scratch and 280.33 s for the framework.

At k=1,000, the framework avoided 10 of 1,930 ordinary searches. The sums of dataset median times were 656.89 s for scratch and 646.53 s for the framework.

Square at k=1,000 refreshed on all dates. Its certified median was lower, but scratch and certified trial ranges overlapped. The difference cannot be attributed to avoiding searches.

### Coverage and correctness

- Online Retail II at k=10 covered 2009-12-01 through 2011-12-09 (604 of 604 trading dates). 4 distinct Spark audits passed.
- French Bakery at k=10 covered 2021-01-02 through 2022-09-30 (600 of 600 trading dates). 4 distinct Spark audits passed.
- Square POS at k=10 covered 2024-01-01 through 2025-12-31 (729 of 729 trading dates). 4 distinct Spark audits passed.
- Online Retail II at k=100 covered 2009-12-01 through 2011-12-09 (604 of 604 trading dates). 4 distinct Spark audits passed.
- French Bakery at k=100 covered 2021-01-02 through 2022-09-30 (600 of 600 trading dates). 4 distinct Spark audits passed.
- Square POS at k=100 covered 2024-01-01 through 2025-12-31 (729 of 729 trading dates). 4 distinct Spark audits passed.
- Online Retail II at k=1000 covered 2009-12-01 through 2011-12-09 (604 of 604 trading dates). 4 distinct Spark audits passed.
- French Bakery at k=1000 covered 2021-01-02 through 2022-09-30 (600 of 600 trading dates). 4 distinct Spark audits passed.
- Square POS at k=1000 covered 2024-01-01 through 2025-12-31 (729 of 729 trading dates). 4 distinct Spark audits passed.

All timed scratch and framework trials agreed on canonical itemset/support fingerprints at every reported date. An initial full search occurs on the first date of every sequence. Subset selection, when applicable, follows the predeclared 30-minute projection for all six local passes. [High-k preflight decisions](preflight/selection.json).

### Policy work and memory

| Dataset | k | Delivery s | Scratch local s | Framework local s | Framework mining s | Tracking s | Rebuild ms | Python peak MiB, scratch / fixed | Shared JVM peak MiB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Online Retail II | 10 | 60.82 | 26.56 | 8.76 | 7.57 | 1.096 | 5.00 | 72 / 72 | 770 |
| French Bakery | 10 | 51.85 | 6.79 | 2.79 | 2.60 | 0.168 | 0.78 | 64 / 64 | 841 |
| Square POS | 10 | 119.14 | 28.34 | 5.17 | 4.09 | 0.999 | 0.67 | 76 / 76 | 850 |
| Online Retail II | 100 | 54.98 | 18.70 | 13.08 | 12.15 | 0.841 | 3.07 | 72 / 72 | 1015 |
| French Bakery | 100 | 47.35 | 8.90 | 9.71 | 9.34 | 0.348 | 1.72 | 64 / 65 | 1040 |
| Square POS | 100 | 112.27 | 41.12 | 42.93 | 41.74 | 1.132 | 3.31 | 77 / 78 | 1046 |
| Online Retail II | 1000 | 36.16 | 74.34 | 93.10 | 91.80 | 1.202 | 10.15 | 74 / 76 | 1015 |
| French Bakery | 1000 | 48.05 | 34.30 | 49.06 | 47.07 | 1.877 | 15.65 | 73 / 75 | 801 |
| Square POS | 1000 | 210.24 | 253.80 | 209.92 | 206.01 | 3.662 | 24.26 | 91 / 94 | 714 |

[Historical measurements](tables/history.csv) give min/max trial times, initialization cost, ordinary-update local and end-to-end time, steady-update p95 latency, ranges of margins, certificate overhead, setup and harness wall time. RSS is a per-worker OS high-water mark. JVM peaks include local Spark execution and audits. The peaks need not coincide. Delivery was measured once and charged equally to each policy. A refresh may mine to rank L+1 and can cost more than a scratch search through k.

## Scalability

All supported cases use seven snapshots with one variable changed at a time. The center is window 4,096, k=25, batch=16. The 65,536-receipt Online Retail II case exceeds its 40,077 eligible receipts. [All scaling results](tables/scaling.csv).

| Dataset | Supported cases | Framework faster, end-to-end | Lowest speedup | Highest speedup |
|---|---:|---:|---:|---:|
| Online Retail II | 11 | 9 | 0.985× | 1.417× |
| French Bakery | 12 | 7 | 0.887× | 1.117× |
| Square POS | 12 | 8 | 0.721× | 1.123× |

| Dataset | Case | Scratch local s | Framework local s | Skips of six |
|---|---|---:|---:|---:|
| Online Retail II | Window 32,768 | 1.4213 | 0.1962 | 6 |
| Online Retail II | k = 1,000 | 1.5851 | 1.4715 | 2 |
| Online Retail II | Arrival batch 1,024 | 0.2554 | 0.2781 | 0 |
| French Bakery | Window 65,536 | 0.2233 | 0.0448 | 6 |
| French Bakery | k = 1,000 | 0.3509 | 0.4561 | 0 |
| French Bakery | Arrival batch 1,024 | 0.0171 | 0.0353 | 0 |
| Square POS | Window 65,536 | 0.2570 | 0.0423 | 6 |
| Square POS | k = 1,000 | 0.1435 | 0.4058 | 0 |
| Square POS | Arrival batch 1,024 | 0.0136 | 0.0238 | 0 |

## Ablation at k=10

Each held-out sequence has 1,024 active receipts and six updates of 16 receipts. Fixed policies use L=13. The original Spark joins and the in-memory tracker both use the receipt certificate for their direct tracker comparison. Adaptive policies use the singleton certificate and their respective capacity menus. Each adaptive policy is charged once for acquiring its calibration input and all local exploration for its own menu. A single seven-step evaluation offers little time to amortize calibration.

| Dataset | Policy | Searches avoided (of 6) | Evaluation s | Calibration s | Charged total s |
|---|---|---:|---:|---:|---:|
| French Bakery | scratch | 0 | 0.540 | 0.000 | 0.540 |
| French Bakery | receipts | 0 | 0.541 | 0.000 | 0.541 |
| French Bakery | singletons | 0 | 0.541 | 0.000 | 0.541 |
| French Bakery | legacy | 4 | 0.542 | 0.571 | 1.113 |
| French Bakery | expanded | 4 | 0.543 | 0.584 | 1.127 |
| French Bakery | spark_tracking_receipts | 0 | 2.749 | 0.000 | 2.749 |
| Online Retail II | scratch | 0 | 0.691 | 0.000 | 0.691 |
| Online Retail II | receipts | 0 | 0.699 | 0.000 | 0.699 |
| Online Retail II | singletons | 5 | 0.655 | 0.000 | 0.655 |
| Online Retail II | legacy | 6 | 0.648 | 1.005 | 1.616 |
| Online Retail II | expanded | 6 | 0.651 | 1.113 | 1.726 |
| Online Retail II | spark_tracking_receipts | 0 | 3.932 | 0.000 | 3.932 |
| Square POS | scratch | 0 | 0.542 | 0.000 | 0.542 |
| Square POS | receipts | 0 | 0.544 | 0.000 | 0.544 |
| Square POS | singletons | 3 | 0.540 | 0.000 | 0.540 |
| Square POS | legacy | 6 | 0.537 | 0.660 | 1.197 |
| Square POS | expanded | 6 | 0.537 | 0.677 | 1.214 |
| Square POS | spark_tracking_receipts | 0 | 2.407 | 0.000 | 2.407 |

## Paper-native comparisons

HTK-Miner supplies the equivalent rolling top-k comparison above. PIHAUPA maintains average-utility patterns on cumulative weighted history. MC-ICFIM estimates closed frequent patterns on cumulative history and is compared with fresh closed mining. aETL estimates support bounds for frequent patterns on static presence baskets. Their candidate sets and utility/support thresholds differ. No cross-objective speedup is computed.

| Dataset | PIHAUPA exact snapshots | MC-ICFIM final coverage at primary support | aETL support and FP/FN |
|---|---:|---:|---|
| Online Retail II | 8/8 | 100% (1 snapshots) | 2.5%: 0/0 |
| French Bakery | 8/8 | 100% (8 snapshots) | 2.5%: 0/0, 0.5%: 16/0 |
| Square POS | 8/8 | 99.01% (8 snapshots) | 2.5%: 0/0 |

Online Retail's primary closed-mining run retains its stop date and guard reason alongside the higher-support run. Native reference runtimes, support errors, rescans, data passes, candidates counted and invalid aETL bounds are available in [the consolidated metrics](comparison.json) and [raw paper runs](papers.json). The frozen notebooks retain their original worked examples and plots.

## Figures and reproducibility

The [vector figure set](figures.pdf) covers historical time, cumulative time, search avoidance, the three scaling axes, memory, retained capacity, ablations, native paper results and failure margins. Capacity sensitivity and high-k margin diagnostics use the preserved TS pilot evidence, identified on their panels. Every final history or scaling file contains raw per-batch timing, exactness fingerprints, margins, decisions and eligibility-window metadata.

From the repository root, run `python -m experiments.comprehensive_tables`, `python -m experiments.comprehensive_figures` with matplotlib installed, and `python -m experiments.comprehensive_report`. See the [execution protocol](../../docs/comprehensive-evaluation.md) for selection rules and [baseline methodology](../../docs/final-evaluation.md) for timing boundaries.
