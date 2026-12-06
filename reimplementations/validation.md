# Reimplementation checks

The notebooks import the mining functions from `miners/`. Run them from the checkout root or the `reimplementations/` folder. Set the environment variables before running the first code cell.

| Setting | Notebooks | Default |
| --- | --- | --- |
| `BASKET_DATASET` | All four | All datasets. Labels are Online Retail II, French Bakery and Square POS. |
| `BASKET_START`, `BASKET_END` | All four | Full history. Dates are ISO dates and both bounds are inclusive. |
| `BASKET_BATCH_SIZE` | PIHAUPA, MC-ICFIM | The notebook's original split. A value overrides it with a fixed receipt count. |
| `BASKET_K` | HTK | 100,1000,10000 |
| `BASKET_SUPPORT` | MC-ICFIM, aETL | The original thresholds in each notebook. |
| `BASKET_UTILITY_LOW`, `BASKET_UTILITY_HIGH` | PIHAUPA | 0.015 and 0.035 |

The saved cells show the original runs. The refactor keeps their outputs and the paper examples.

- HTK-Miner and HTK-negFIN can emit zero-support combinations when fewer than `k` positive-support patterns exist. Both include all ties at a positive kth cutoff as in the paper.
- The aETL paper example reproduced eight false positives and 38 invalid intervals in the complete audit. The saved 0.5% bakery run recorded 16 false positives and 26 invalid intervals. The 2.5% runs matched the exact reference on all three datasets.
- MC-ICFIM estimates closed-itemset supports. The worked example returns an estimated support of 10.33 for an itemset with true support 9.
- PIHAUPA uses cumulative history and average utility. Its worked example reproduces the build, update and rescan decisions and agrees with exhaustive enumeration at each step.
