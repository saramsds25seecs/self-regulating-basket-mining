# Certificate and fixed-capacity pilots

The 18 configurations use the same held-out windows, HTK search engine, cleaned receipts and top-k tie rule as the in-memory pilot. Every run includes the initial refresh and six updates of 16 receipts. L is rounded up to the next integer. For the certificate ablation, compare the two rows with L/k = 2. The other rows measure capacity sensitivity. Each policy receives the same measured Spark delivery cost. Total time includes delivery and local work. Mining includes the search through rank L+1. Tracking includes the certificate timer. Rebuild measures adoption of HTK counts. Session startup, shared staging and reference verification are excluded.

Each timing is a sum of within-configuration medians. Online Retail II at window 4,096 and k=25 and French Bakery at window 8,192 and k=1,000 have three trials. Other settings have one. Delivery is shared across timing repeats. Certificate and capacity order is shuffled with a fixed seed within each trial. Scratch runs first. Raw per-batch times, decisions and exactness checks are in [the saved results](certificate_capacity.json).

## All 18 configurations

| Certificate | L/k | Searches | Skips | Total s | Mining s | Tracking ms | Rebuild ms | Certificate ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| scratch | — | 126 | 0 | 41.956 | 16.309 | 0.000 | 0.000 | 0.000 |
| receipts | 1.0 | 123 | 3 | 42.844 | 17.133 | 56.899 | 0.666 | 0.145 |
| receipts | 1.1 | 120 | 6 | 44.614 | 18.891 | 68.863 | 0.723 | 0.155 |
| receipts | 1.25 | 108 | 18 | 43.400 | 17.675 | 67.985 | 0.814 | 0.152 |
| receipts | 1.5 | 98 | 28 | 40.121 | 14.383 | 82.340 | 0.746 | 0.181 |
| receipts | 2.0 | 88 | 38 | 42.265 | 16.511 | 100.526 | 0.848 | 0.149 |
| receipts | 4.0 | 63 | 63 | 43.537 | 17.699 | 181.575 | 1.561 | 0.184 |
| singletons | 1.0 | 115 | 11 | 44.847 | 19.127 | 67.145 | 0.680 | 8.420 |
| singletons | 1.1 | 83 | 43 | 41.581 | 15.850 | 78.095 | 0.627 | 11.139 |
| singletons | 1.25 | 67 | 59 | 30.671 | 4.935 | 81.589 | 0.441 | 10.465 |
| singletons | 1.5 | 55 | 71 | 31.648 | 5.904 | 92.662 | 0.460 | 10.292 |
| singletons | 2.0 | 45 | 81 | 32.921 | 7.153 | 112.759 | 0.548 | 11.373 |
| singletons | 4.0 | 37 | 89 | 35.054 | 9.195 | 206.362 | 0.861 | 14.856 |

## The three configurations with k = 1,000

| Certificate | L/k | Searches | Skips | Total s | Mining s | Tracking ms | Rebuild ms | Certificate ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| scratch | — | 21 | 0 | 17.009 | 13.239 | 0.000 | 0.000 | 0.000 |
| receipts | 1.0 | 21 | 0 | 17.484 | 13.682 | 29.116 | 0.309 | 0.023 |
| receipts | 1.1 | 21 | 0 | 19.433 | 15.617 | 42.315 | 0.364 | 0.032 |
| receipts | 1.25 | 21 | 0 | 19.433 | 15.618 | 41.410 | 0.447 | 0.030 |
| receipts | 1.5 | 18 | 3 | 16.264 | 12.437 | 54.007 | 0.415 | 0.037 |
| receipts | 2.0 | 18 | 3 | 18.452 | 14.604 | 74.139 | 0.560 | 0.037 |
| receipts | 4.0 | 17 | 4 | 19.302 | 15.398 | 127.549 | 1.303 | 0.038 |
| singletons | 1.0 | 21 | 0 | 20.213 | 16.404 | 35.635 | 0.342 | 1.351 |
| singletons | 1.1 | 19 | 2 | 18.268 | 14.454 | 41.732 | 0.345 | 1.527 |
| singletons | 1.25 | 16 | 5 | 7.827 | 4.011 | 43.393 | 0.251 | 1.285 |
| singletons | 1.5 | 15 | 6 | 8.961 | 5.129 | 59.480 | 0.275 | 2.277 |
| singletons | 2.0 | 15 | 6 | 9.898 | 6.058 | 68.512 | 0.401 | 1.239 |
| singletons | 4.0 | 15 | 6 | 11.738 | 7.816 | 148.648 | 0.751 | 1.736 |

## Per-dataset results at k = 1,000

| Dataset | Certificate | L/k | Full searches | Total s | Median trial mining s |
|---|---|---:|---:|---:|---:|
| bakery | receipts | 1.0 | 7 | 1.154 | 0.403 |
| bakery | receipts | 1.1 | 7 | 1.158 | 0.405 |
| bakery | receipts | 1.25 | 7 | 1.205 | 0.451 |
| bakery | receipts | 1.5 | 7 | 1.301 | 0.547 |
| bakery | receipts | 2.0 | 7 | 2.241 | 1.480 |
| bakery | receipts | 4.0 | 7 | 2.359 | 1.579 |
| bakery | scratch | — | 7 | 1.193 | 0.454 |
| bakery | singletons | 1.0 | 7 | 1.160 | 0.410 |
| bakery | singletons | 1.1 | 7 | 1.218 | 0.468 |
| bakery | singletons | 1.25 | 7 | 1.218 | 0.463 |
| bakery | singletons | 1.5 | 7 | 1.415 | 0.658 |
| bakery | singletons | 2.0 | 7 | 2.327 | 1.565 |
| bakery | singletons | 4.0 | 7 | 2.619 | 1.830 |
| online_retail | receipts | 1.0 | 7 | 15.344 | 12.904 |
| online_retail | receipts | 1.1 | 7 | 17.102 | 14.659 |
| online_retail | receipts | 1.25 | 7 | 17.130 | 14.685 |
| online_retail | receipts | 1.5 | 4 | 13.554 | 11.105 |
| online_retail | receipts | 2.0 | 4 | 14.287 | 11.836 |
| online_retail | receipts | 4.0 | 3 | 14.924 | 12.461 |
| online_retail | scratch | — | 7 | 14.687 | 12.257 |
| online_retail | singletons | 1.0 | 7 | 18.001 | 15.555 |
| online_retail | singletons | 1.1 | 5 | 15.949 | 13.499 |
| online_retail | singletons | 1.25 | 2 | 5.511 | 3.068 |
| online_retail | singletons | 1.5 | 1 | 6.204 | 3.749 |
| online_retail | singletons | 2.0 | 1 | 5.875 | 3.428 |
| online_retail | singletons | 4.0 | 1 | 7.242 | 4.766 |
| square | receipts | 1.0 | 7 | 0.986 | 0.374 |
| square | receipts | 1.1 | 7 | 1.172 | 0.554 |
| square | receipts | 1.25 | 7 | 1.097 | 0.482 |
| square | receipts | 1.5 | 7 | 1.408 | 0.785 |
| square | receipts | 2.0 | 7 | 1.923 | 1.288 |
| square | receipts | 4.0 | 7 | 2.019 | 1.358 |
| square | scratch | — | 7 | 1.130 | 0.528 |
| square | singletons | 1.0 | 7 | 1.051 | 0.439 |
| square | singletons | 1.1 | 7 | 1.101 | 0.487 |
| square | singletons | 1.25 | 7 | 1.098 | 0.481 |
| square | singletons | 1.5 | 7 | 1.342 | 0.723 |
| square | singletons | 2.0 | 7 | 1.696 | 1.066 |
| square | singletons | 4.0 | 7 | 1.876 | 1.220 |

## Timing repeatability at L = 2k

| Dataset | k | Certificate | Total seconds, trial order |
|---|---:|---|---|
| bakery | 1000 | receipts | 2.220, 2.577, 2.241 |
| bakery | 1000 | scratch | 1.193, 1.235, 1.176 |
| bakery | 1000 | singletons | 2.362, 2.327, 2.312 |
| online_retail | 25 | receipts | 1.757, 1.672, 1.937 |
| online_retail | 25 | scratch | 1.841, 1.888, 1.914 |
| online_retail | 25 | singletons | 1.621, 1.615, 1.618 |
