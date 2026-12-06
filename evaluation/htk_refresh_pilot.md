# HTK-Miner refresh pilot

The experiment uses the same Python HTK-Miner implementation in TS mode for all three policies. The baseline runs top-k from scratch on each active window. The other two policies keep exact support counts in Spark and run HTK-Miner when the certificate requires discovery. Fixed L uses twice k. Adaptive L chooses between twice and four times k based on measured tracking, mining and rebuild costs. It can change sizes during a refresh.

## Bound and ties

On a refresh, the adapter requests the first L+1 ranks. HTK-Miner includes every itemset tied at the requested cutoff. The adapter sorts by descending support and then by itemset, keeps the first L patterns, and uses the support of rank L+1 as B₀. If the window contains only L or fewer positive-support patterns, B₀ is zero. A tie split at the buffer boundary therefore leaves the tied support in the outsider bound. All ties at rank k are published, including patterns outside the bounded tracking set during a refresh.

Each admitted basket can increase an outsider's support by at most one, and expired baskets can only reduce it. The skip rule stays B₀ + A < θ, with A equal to the number of admissions since the last refresh and θ equal to the current tenth or twenty-fifth retained support. Equality triggers full discovery. Spark counts arrivals and candidate matches in one action. Only full HTK searches collect the active window's item arrays; candidate support deltas are aggregated in Spark.

## Workload and timing

The experiment checks k=10 and k=25 with 1,024- and 4,096-receipt windows on Online Retail II, French Bakery, and synthetic Square POS. Each window advances by 16 receipts. Calibration uses the earliest slice and the test uses the latest slice for each dataset and window size. The timed test includes the initial search and six updates. Doubling L can increase matching and rebuild work even when it avoids a search.

All policies use identical baskets, window boundaries and output ties within a configuration. Each certified result is checked against full HTK-Miner on every test batch. An additional Spark FP-Growth audit checks the first and last windows. Timings include HTK's transfer from Spark into the Python driver. Spark startup, common input preparation and the reference audits are outside the policy timers. Search time excluding transfer can include query setup and ranking. The window-size comparison measures local scaling. Spark still distributes preprocessing and support counting, while HTK's search and snapshot transfer are limited by a single driver.

All three timed policies discard zero-support candidates during HTK search. This handles windows with fewer observed itemsets than the requested rank without enumerating combinations that never occurred. The notebook defaults remain available for reproducing its saved runs.

## Pilot results

Both certified policies matched full HTK-Miner on all 84 held-out batches per policy. The 24 independent FP-Growth audits also agreed. Totals below sum the four configurations per dataset. Each configuration is one local run.

| Dataset | Full HTK-Miner | Certified fixed | Certified adaptive |
| --- | ---: | ---: | ---: |
| Online Retail II | 6.77 s, 28 searches | 20.69 s, 17 searches | 16.63 s, 10 searches |
| French Bakery | 3.19 s, 28 searches | 11.96 s, 19 searches | 10.47 s, 13 searches |
| Square POS | 3.54 s, 28 searches | 12.47 s, 21 searches | 7.88 s, 11 searches |

From-scratch HTK-Miner was fastest in all 12 configurations. Fixed avoided 27 of 84 searches and adaptive avoided 50. Tracking and rebuilds totaled 35.09 s for fixed and 28.95 s for adaptive. Full HTK-Miner spent 10.98 s transferring windows, compared with 6.54 s for fixed and 3.40 s for adaptive. Avoiding transfers and mining did not make up for maintenance in these runs. Adaptive was faster than fixed in 11 of 12 configurations and resized once after its initial selection.

Across both k values and all datasets, the fixed policy searched 40 of 42 times at 1,024 receipts and 17 of 42 times at 4,096 receipts. Adaptive searched 25 and 9 times, respectively. The larger window improved search avoidance with the arrival size held at 16 receipts. Full HTK-Miner was still faster at both window sizes.

The [per-batch pilot log](htk_refresh_pilot.json) records full searches, skips, transfer time, tracking and rebuild time, adaptive choices, tracking capacity and exact agreement. The existing [Spark pilot](adaptive.json), [monthly replay](full_history.json), and [paper comparison](paper_comparison.md) retain their original results.
