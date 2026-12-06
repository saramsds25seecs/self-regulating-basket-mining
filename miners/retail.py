"""Weighted receipts for the average-utility experiments."""

import gzip
import zipfile

import pandas as pd

ARCHIVES = {"Square POS": "A Synthetic Multi-Store Retail Point-of-Sale Trans.zip",
            "Online Retail II": "Online Retail II.zip",
            "French Bakery": "French bakery daily sales.zip"}


def weighted_receipts(data_dir, label, start=None, end=None, limit=None):
    """Return baskets weighted by quantity times first eligible unit price and their dates."""
    with zipfile.ZipFile(data_dir / ARCHIVES[label]) as z:
        if label == "Square POS":
            member = next(n for n in z.namelist() if n.endswith(".csv.gz"))
            with z.open(member) as raw, gzip.GzipFile(fileobj=raw) as stream:
                df = pd.read_csv(stream, usecols=["Date","Time","Location","Transaction ID","SKU",
                    "Event Type","Qty","Unit Price","Unit Cost"], dtype={"SKU":str})
            df = df[df["Event Type"].eq("Payment")].copy()
            df["date"] = pd.to_datetime(df["Date"] + " " + df["Time"])
            df["id"] = df["Location"] + "|" + df["Transaction ID"]
            df["weight"] = df["Unit Price"] - df["Unit Cost"]
            df = df.rename(columns={"SKU":"item","Qty":"qty"})
        elif label == "French Bakery":
            with z.open("Bakery sales.csv") as stream:
                df = pd.read_csv(stream, encoding="utf-8-sig", dtype={"ticket_number":str},
                    usecols=["date","time","ticket_number","article","Quantity","unit_price"])
            df["date"] = pd.to_datetime(df["date"] + " " + df["time"], errors="coerce")
            # Prices use a decimal comma and a euro symbol in the raw CSV.
            price = (df.unit_price.str.replace(r"[^0-9,.-]", "", regex=True)
                     .str.replace(",", ".", regex=False))
            df["weight"] = pd.to_numeric(price, errors="coerce")
            df = df.rename(columns={"ticket_number":"id","article":"item","Quantity":"qty"})
            df["item"] = df["item"].str.strip().replace("", pd.NA)
            # A ticket should have one timestamp even when it spans several product rows.
            if df.dropna(subset=["id","date"]).groupby("id").date.nunique().gt(1).any():
                raise ValueError("Found a bakery ticket number reused at another timestamp.")
        else:
            with z.open("online_retail_II.csv") as stream:
                df = pd.read_csv(stream, encoding="latin1", dtype={"StockCode":str,"Invoice":str},
                    usecols=["Invoice","InvoiceDate","StockCode","Price","Quantity"])
            df = df[~df.Invoice.str.startswith("C", na=False)].copy()
            df["date"] = pd.to_datetime(df.InvoiceDate)
            df = df.rename(columns={"Invoice":"id","StockCode":"item","Quantity":"qty","Price":"weight"})
    df = df.dropna(subset=["date","id","item","qty","weight"])
    df["cents"] = (df.weight * 100).round().astype(int)
    df = df[(df.qty > 0) & (df.cents > 0)].sort_values(["date","id"], kind="stable")
    # I look up each product’s first eligible weight once, so it stays fixed across batches.
    prices = df.drop_duplicates("item").set_index("item").cents.to_dict()
    # Keep whole receipts by applying the date range to their first eligible timestamp.
    first = df.drop_duplicates("id").set_index("id")["date"].dt.normalize()
    if start:
        first = first[first >= pd.Timestamp(start)]
    if end:
        first = first[first <= pd.Timestamp(end)]
    if first.empty:
        raise ValueError(f"No eligible receipts for {label} in the selected date range.")
    ids = first.index.tolist()[:limit]
    lines = df[df.id.isin(ids)].groupby(["id","item"],sort=False).qty.sum()
    # Add quantities for repeated items first, then build one dictionary per receipt.
    baskets = {key: {} for key in ids}
    if lines.mod(1).ne(0).any():
        raise ValueError("Found a non-integral basket quantity.")
    for (key,item), qty in lines.items():
        baskets[key][item] = int(qty) * prices[item]
    days = df.drop_duplicates("id").set_index("id").loc[ids,"date"]
    return list(baskets.values()), days.reset_index(drop=True)
