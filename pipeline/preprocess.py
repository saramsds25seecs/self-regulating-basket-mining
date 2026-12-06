"""Build one row per complete receipt from the repository's retail archives."""

import argparse
import gzip
import shutil
import tempfile
from pathlib import Path
from zipfile import ZipFile

from pyspark.sql import SparkSession, functions as F


# Receipt counts and first multi-item receipts from datasets/Exploration.ipynb.
SOURCES = {
    "online_retail": ("Online Retail II.zip", "online_retail_II.csv", 40077,
                      "489434", "21232 21523 21871 22041 22064 79323P 79323W 85048"),
    "bakery": ("French bakery daily sales.zip", "Bakery sales.csv", 135685,
               "150040.0", "BAGUETTE|PAIN AU CHOCOLAT"),
    "square": ("A Synthetic Multi-Store Retail Point-of-Sale Trans.zip",
               "01_square_item_sales_detail_24mo.csv.gz", 576242,
               "Store 01 - Austin|TXN1000004", "SQ-1013 SQ-1027"),
}


def baskets(spark, name, csv_path):
    c = F.col
    encoding = "ISO-8859-1" if name == "online_retail" else "UTF-8"
    rows = (spark.read.option("header", True).option("encoding", encoding)
            .option("multiLine", True).option("escape", '"')
            .option("mode", "FAILFAST").csv(str(csv_path)))
    if name == "online_retail":
        rows = rows.filter(~c("Invoice").startswith("C"))
        receipt, item, date = c("Invoice"), c("StockCode"), c("InvoiceDate")
        qty, value = c("Quantity"), c("Price")
    elif name == "bakery":
        receipt, item = c("ticket_number"), F.trim(c("article"))
        date = F.concat_ws(" ", "date", "time")
        qty = c("Quantity")
        value = F.regexp_replace(F.regexp_replace("unit_price", "[^0-9,.-]", ""), ",", ".")
    else:
        rows = rows.filter(c("Event Type") == "Payment")
        receipt = F.concat(c("Location"), F.lit("|"), c("Transaction ID"))
        item, date = c("SKU"), F.concat_ws(" ", "Date", "Time")
        qty, value = c("Qty"), c("Unit Price").cast("double") - c("Unit Cost").cast("double")
    lines = (rows.select(receipt.alias("receipt"), item.alias("item"),
                         F.to_timestamp(date).alias("timestamp"),
                         qty.cast("double").alias("quantity"), value.cast("double").alias("value"))
             .dropna().filter((c("item") != "") & (c("quantity") > 0)
                              & (F.bround(c("value") * 100) > 0)))
    return (lines.groupBy("receipt").agg(F.min("timestamp").alias("timestamp"),
                                         F.sort_array(F.collect_set("item")).alias("items"))
            .withColumn("batch_date", F.to_date("timestamp")))


def prepare(spark, source, destination):
    destination.parent.mkdir(parents=True, exist_ok=True)
    if destination.exists():
        raise FileExistsError(destination)
    with tempfile.TemporaryDirectory(dir=destination.parent) as tmp:
        stage = Path(tmp)
        for name, (archive, filename, count, receipt, products) in SOURCES.items():
            csv_path = stage / "lines.csv"
            with ZipFile(source / archive) as z:
                member, = [p for p in z.namelist() if Path(p).name == filename]
                with z.open(member) as raw, csv_path.open("wb") as output:
                    if filename.endswith(".gz"):
                        with gzip.GzipFile(fileobj=raw) as decoded:
                            shutil.copyfileobj(decoded, output)
                    else:
                        shutil.copyfileobj(raw, output)
            target = stage / "prepared" / name
            baskets(spark, name, csv_path).write.parquet(str(target))
            saved = spark.read.parquet(str(target))
            actual = saved.count()
            sample = saved.filter(F.col("receipt") == receipt).select("items").first()
            expected = products.split("|" if name == "bakery" else " ")
            if actual != count or sample is None or sample.items != sorted(expected):
                raise ValueError(f"{name}: observed {actual} receipts, sample {sample}")
            print(f"{name}: verified {actual} receipts and sample {receipt}", flush=True)
        (stage / "prepared").rename(destination)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, default=Path("datasets"))
    parser.add_argument("--output", type=Path, default=Path("prepared"))
    args = parser.parse_args()
    spark = SparkSession.builder.appName("Retail basket preprocessing").getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    try:
        prepare(spark, args.source.resolve(), args.output.resolve())
    finally:
        spark.stop()
