# HTK refresh with in-memory support tracking

Spark reads the existing cleaned Parquet baskets, selects receipts in timestamp order and assigns the original 16-receipt buckets. It sends the initial window once and only new buckets thereafter. Each policy keeps the active baskets on the driver, including scratch HTK. Expired baskets come from that same local window. All three policies use the existing HTK-Miner in TS mode.

## What the timers cover

The 12 replication settings use the original earliest calibration slices (three updates) and latest held-out slices (six updates after initialization), window sizes 1,024 and 4,096, and k of 10 and 25. Six additional settings use 8,192 receipts and k of 100 and 1,000. Fixed uses L = 2k. Adaptive uses the original cost policy over 2k and 4k. Calibration times are recorded separately.

Per-batch elapsed time adds measured local policy time to measured Spark delivery time. Each delivery includes filtering, collection, deserialization and creating Python receipt buckets. The driver replays the same delivered batch for all policies and charges the identical measured delivery time to each. Shared Spark startup, preparation and independent audits are excluded. Timings are one replay in a fixed policy order on local[2]. Small differences can change across runs. The earlier pilot transferred a whole window on each search and counted candidates in Spark. Historical versus optimized timings therefore measure the combined implementation change. The new scratch comparison isolates the certificate with common input delivery.

## State and correctness

The tracker stores exact HTK totals and the active receipt buckets. Each update builds one inverted index for arrivals and another for departures. An item's integer mask has one bit per receipt in that delta. Intersecting the masks of the items in a pattern and counting the set bits gives its exact support in the delta. The tracker adds the arriving support and subtracts the departing support. On refresh the same receipt buckets feed HTK. The new buffer takes its support map directly from the miner, eliminating the second scan. The reported rebuild timer measures adoption of that map. Ranking and constructing the map are included in mining time.

HTK mines through rank L+1, includes all kth ties on publication, retains at most L patterns and uses the first excluded support as the outsider bound. The strict B0 + A < theta rule is unchanged. Changed buffer capacity takes effect at refresh. The driver retains one active window per running policy. Window-size experiments measure single-driver scaling.

## Spark state profile

One instrumented update and rebuild per dataset used k=25, L=50 and 4,096 active receipts. Times are seconds. Executor CPU is the sum over reported tasks. Socket collection includes waiting for bytes and decoding them on the Python side.

| Dataset | Phase | Wall | Executor CPU | Task scheduling delay | Python socket collection |
|---|---|---:|---:|---:|---:|
| Online Retail II | Update | 0.550 | 0.078 | 0.017 | 0.015 |
| Online Retail II | Rebuild | 4.144 | 1.594 | 0.023 | 0.117 |
| French Bakery | Update | 0.357 | 0.016 | 0.020 | 0.027 |
| French Bakery | Rebuild | 0.685 | 0.141 | 0.018 | 0.055 |
| Square POS | Update | 0.332 | 0.031 | 0.012 | 0.014 |
| Square POS | Rebuild | 0.491 | 0.141 | 0.033 | 0.041 |

Spark reported 14–29 ms of summed executor task deserialization and 0–19 ms of result serialization per phase. The profiler records stage/task metrics, driver CPU, result sizes and returned row counts in [the raw profile](htk_state_profile.json). The measurements overlap. Driver planning, job submission, JVM work, inter-process waits and task overlap prevent an additive wall-time decomposition. Socket collection does not isolate wire time. The Online Retail rebuild ran first and includes warm-up effects.

## Choosing the delta counter

We timed a horizontal subset scan, intersections of Python transaction-ID sets, and intersections of integer masks on the same synthetic 16-receipt deltas. All returned identical counts. Bitsets were fastest in five of six settings. For 2,000 candidates they took 1.73–2.05 ms, compared with 5.16–5.57 ms for sets and 12.76–14.26 ms for horizontal scans. At 20 candidates and 20 items per basket, the direct scan took 0.125 ms versus 0.165 ms for masks. Short delta masks and larger retained buffers favored bitsets. See [all timings](local_count_options.json).

## Held-out results

Each cell gives seconds including delivery, followed by the number of full searches out of seven. These totals include the initial refresh.

| Dataset | Window | k | Scratch HTK | Fixed | Adaptive |
|---|---:|---:|---:|---:|---:|
| Online Retail II | 1024 | 10 | 1.440 / 7 | 1.444 / 5 | 1.410 / 4 |
| Online Retail II | 1024 | 25 | 1.432 / 7 | 1.446 / 7 | 1.444 / 4 |
| French Bakery | 1024 | 10 | 0.905 / 7 | 0.906 / 7 | 0.904 / 4 |
| French Bakery | 1024 | 25 | 0.907 / 7 | 0.911 / 7 | 0.917 / 5 |
| Square POS | 1024 | 10 | 0.676 / 7 | 0.681 / 7 | 0.681 / 7 |
| Square POS | 1024 | 25 | 0.685 / 7 | 0.697 / 7 | 0.699 / 4 |
| Online Retail II | 4096 | 10 | 1.263 / 7 | 1.030 / 2 | 1.017 / 2 |
| Online Retail II | 4096 | 25 | 1.255 / 7 | 1.142 / 3 | 1.060 / 1 |
| French Bakery | 4096 | 10 | 1.333 / 7 | 1.311 / 2 | 1.313 / 2 |
| French Bakery | 4096 | 25 | 1.344 / 7 | 1.322 / 3 | 1.326 / 2 |
| Square POS | 4096 | 10 | 0.785 / 7 | 0.775 / 3 | 0.780 / 2 |
| Square POS | 4096 | 25 | 0.803 / 7 | 0.807 / 4 | 0.780 / 1 |
| Online Retail II | 8192 | 100 | 4.620 / 7 | 3.248 / 2 | 2.975 / 2 |
| Online Retail II | 8192 | 1000 | 18.497 / 7 | 25.341 / 4 | 26.205 / 4 |
| French Bakery | 8192 | 100 | 1.818 / 7 | 1.814 / 4 | 1.802 / 4 |
| French Bakery | 8192 | 1000 | 2.508 / 7 | 3.987 / 7 | 3.424 / 7 |
| Square POS | 8192 | 100 | 0.976 / 7 | 0.956 / 7 | 0.980 / 7 |
| Square POS | 8192 | 1000 | 1.382 / 7 | 2.296 / 7 | 1.789 / 7 |

The original 12 configurations used identical date ranges and all 84 fixed decisions matched the earlier Spark tracker. Fixed maintenance (tracking plus rebuild) fell from 35.09 s to 0.021 s and adaptive from 28.95 s to 0.020 s. Across the 12 settings, total elapsed time was 12.83 s for scratch, 12.47 s for fixed and 12.33 s for adaptive. Delivery accounted for 11.78 s for each policy. The earlier implementation took 13.50 s, 45.11 s and 34.97 s respectively. Adaptive avoided 46 of 84 searches here, compared with 50 of 84 previously. Its cost-based choices can change with implementation and timing noise.

At 8,192 receipts and k=100, Online Retail benefited most. Both policies ran two searches in seven batches. At k=1,000, scratch won on every dataset. In Online Retail, even four searches through the larger buffer cost more than seven searches through rank 1,000. Bakery and Square required all seven searches. Across all six larger-window settings, scratch took 29.80 s, fixed 37.64 s and adaptive 37.18 s. These six settings change both window size and k relative to the original pilot. They do not independently estimate the effect of window size at k=1,000.

Per-batch decisions, costs and adaptive choices are in [the pilot results](local_htk_pilot.json). Independent depth-first transaction-ID intersections verify the ranking, fixed buffer membership and first excluded support on each held-out snapshot. The [audit records](local_htk_audit.json) retain the thresholds and number of published patterns. The exhaustive rolling-window fixtures also check supports after expiry, the current outsider inequality, skipped-window thresholds and duplicate delivery.
