# Retail datasets and exploratory results

We started by turning sales lines into baskets. An invoice or ticket can
span several rows, so we grouped the rows by receipt and counted each
distinct product once per basket. For Square POS, we used the store and
transaction ID together to identify a receipt.

## What we worked with

| Dataset | Source | Raw rows | Baskets after cleaning | Median basket size |
| --- | --- | ---: | ---: | ---: |
| Square POS | Synthetic multi-store sales | 970,838 | 576,242 | 1 |
| [Online Retail II](https://doi.org/10.24432/C5CG6D) | Real online retail invoices | 1,067,371 | 40,077 | 15 |
| [French Bakery Daily Sales](https://www.kaggle.com/datasets/matthieugimbert/french-bakery-daily-sales) | Real sales from one bakery | 234,005 | 135,685 | 1 |

We removed cancelled invoices from Online Retail II and kept payment
events with positive unit margins in Square POS. We also filtered out
rows with missing basket fields or nonpositive quantities. The table
shows how many baskets went into the mining experiments after filtering.

## What stood out

Online Retail II had the fewest baskets, but they were much fuller.
About 87% contained at least three distinct products, compared with 17%
for Square POS and 19% for the bakery. That was the clearest difference we
found. A dataset with fewer receipts can still give the miner more product
combinations to check.

![Distribution of distinct products per basket](figures/basket-size-distribution.png)

The monthly plots also show that receipts arrive unevenly over time.
That gives us a reason to test the pipeline on batches in date order.
We want to see what happens when a busy period arrives and whether the
patterns from earlier batches still hold.

![Monthly receipt counts for the three datasets](figures/monthly-receipt-counts.png)

The [exploration notebook](Exploration.ipynb) has the cleaning steps,
sample receipts, and the full set of plots, including the most frequent
products in each dataset.
