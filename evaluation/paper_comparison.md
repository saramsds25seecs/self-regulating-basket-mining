# Daily mining and the paper implementations

The daily Spark benchmark uses trading-date arrivals and a rolling three-calendar-month window. The lower date boundary is exclusive and the update date is inclusive. Spark and HTK-Miner consume the same window and include every positive-support itemset tied at the tenth support. The reimplementation checks below use each paper's own output definition and reference.

| Method | Workload and reference | Where it saved work | Where it struggled |
| --- | --- | --- | --- |
| Spark certified refresh | Exact top-k on the same rolling window as full Spark and daily HTK-Miner. | A successful certificate avoids the next FP-Growth search. The daily log records saved searches and their total cost, including count maintenance and rebuilds. | A large arrival count or a low cutoff can force full mining after candidate maintenance. Monthly replay forced a search in every window. |
| PIHAUPA | Native average utility over cumulative history. Seven final trading days per dataset follow a build of the entire earlier history. An independent exact utility search checks every result. | All 21 daily updates avoided rescans. All 24 audited snapshots, including initial builds, matched exactly. | The earlier large-batch notebook run rescanned on all four insertions per dataset. The cumulative utility output and reference are different from windowed top-k frequency. |
| MC-ICFIM | Native closed frequent itemsets. Same dated chunks as the PIHAUPA check, with a fresh exact closed-itemset mine on the cumulative history. | Across seven updates, Square took 0.97 s vs. 31.20 s for fresh mines. Bakery took 0.14 s vs. 2.67 s. Final coverage was 99.01% and 100%, with average support errors of 0.87% and 0.42%, respectively. | At the notebook's 1% support, Online Retail II completed the initial build through 2011-12-01. On 2011-12-02 the port hit its subset guard on a closed itemset of size 35. The 1% trial stopped there. |
| aETL-Miner | Static full dataset. An exact Apriori pass counts candidates at the same support threshold, and the independent notebook audit checks the intervals. | At 2.5% support, Online Retail II and Bakery each took two passes and avoided counting two and one candidates of size three or larger, respectively. All three runs had zero false positives and negatives. | Square had no candidates of size three or larger. Exact Apriori used one pass and the aETL path used two. On Bakery at 0.5%, both used two passes, and aETL produced 16 false positives and 26 invalid intervals. |
| HTK-Miner and HTK-negFIN | Saved notebook snapshot tests at their original values of k. The daily benchmark separately runs HTK-Miner in TS mode at k=10 on the same rolling window as Spark. | The snapshot checks establish exact support rankings. Daily Spark-to-Python transfer and HTK mining are timed separately and included in the end-to-end total. | The notebook port can emit zero-support patterns when the total number of observed patterns is below k. The daily adapter filters those zero-support outputs. |

## PIHAUPA update cost

The update totals exclude the initial build. The fresh-reference times use the exact utility implementation from the notebook. The reference exists to check utility values and includes its own search work.

| Dataset | Update time for seven days | Exact reference time | Full rescans after build |
| --- | ---: | ---: | ---: |
| Online Retail II | 0.007 s | 8.456 s | 0 |
| French Bakery | 0.011 s | 5.698 s | 0 |
| Square POS | 0.067 s | 13.474 s | 0 |

The two paper-method replays use the final seven trading dates and the original notebook support or utility thresholds. An additional Online Retail II run at 5% support completed all seven MC-ICFIM updates in 0.26 s versus 2.49 s for the fresh mines. Final coverage was 96.30%, with 0.47% average support error. The Spark monthly and 16-basket runs are separate experiments. The paper timings are single runs taken while the daily Spark run was active.

The [paper results](papers.json) contain the per-update audits, exact references and stop reason. The [notebook checks](../reimplementations/validation.md) record the earlier discrepancies.

## Same-window daily benchmark checkpoint

This checkpoint covers the completed prefixes while the full daily jobs continue. All three exact alternatives agreed with every-day Spark on every listed date. HTK's total includes transfer from Spark to Python. Spark startup, common input preparation and the agreement checks are outside the policy timers.

| Dataset | Completed dates | Daily Spark | Adaptive Spark | Adaptive searches | Daily HTK-Miner |
| --- | ---: | ---: | ---: | ---: | ---: |
| Online Retail II | 254 of 604 | 348.80 s | 466.97 s | 113 of 254 | 77.40 s |
| French Bakery | 93 of 600 | 177.39 s | 270.51 s | 71 of 93 | 31.68 s |
| Square POS | 53 of 729 | 148.30 s | 275.80 s | 53 of 53 | 39.40 s |

The [frozen checkpoint](daily_prefix.json) also has fixed-buffer results, update dates, transfer times, counts of stale periodic results, and the per-batch agreement audit. The earlier [16-basket comparison](adaptive.json) and [monthly comparison](full_history.json) retain their own inputs and results.
