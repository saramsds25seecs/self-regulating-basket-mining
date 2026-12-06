"""Build a Spark relation from a small set of driver-side rows."""

import json
from pathlib import Path

from pyspark.sql import functions as F


def read_prepared(spark, source):
    folder = Path("prepared", source).resolve()
    parts = sorted(folder.glob("part-*.parquet"))
    if not parts or not (folder / "_SUCCESS").is_file():
        raise FileNotFoundError(f"No complete Parquet output at {folder}")
    return spark.read.parquet(*(part.as_posix() for part in parts))


def local_rows(spark, rows, fields):
    """Use a SQL literal for fixtures, candidate lists and bounded replay batches."""
    data = [dict(zip(fields, row)) for row in rows]
    schema = "ARRAY<STRUCT<" + ", ".join(f"{name}: {kind}" for name, kind in fields.items()) + ">>"
    return (spark.range(1)
            .select(F.explode(F.from_json(F.lit(json.dumps(data)), schema)).alias("row"))
            .select("row.*"))
