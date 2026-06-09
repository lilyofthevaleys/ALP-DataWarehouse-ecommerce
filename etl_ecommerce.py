"""
End-to-End ETL — Brazilian E-Commerce (Olist) Dimensional Data Warehouse
========================================================================
AFL-3 & ALP / Data Warehouse 2025-2 — Universitas Ciputra

Pipeline: MySQL (source)  ->  Transform (star schema)  ->  CSV + BigQuery (load)

This script is structured so it can be pasted cell-by-cell into Google Colab.
Each STEP below corresponds to one notebook cell.

Design summary (fixes the issues found in the previous version):
  * Two fact tables at their CORRECT grain (no fan-out, no payment double-count):
      - FactSales  : grain = one row per order item  (additive: price, freight_value)
      - FactOrder  : grain = one row per order        (payment totals, review, delivery)
  * DimDate added (proper calendar dimension, surrogate yyyymmdd).
  * DimCustomer deduplicated to one row per customer_unique_id.
  * DimGeography conformed (zip_code_prefix grain) — shared by customer & seller,
    so geography lives in ONE place.
  * DimPayment kept as a small lookup; payment measures live in FactOrder /
    a payment bridge, not on the item-grain fact.
  * Standardised text (Title Case cities), parsed dates, handled missing values.
"""

import pandas as pd
import numpy as np
from sqlalchemy import create_engine

# ---------------------------------------------------------------------------
# CONFIG
# ---------------------------------------------------------------------------
MYSQL = dict(host="103.103.138.170", port=3306, user="isb24",
             password="isb24", db="brazilian_ecommerce")   # NB: one 'l'

OUT_DIR = "."          # where corrected CSVs are written
WRITE_CSV = True

# BigQuery (fill in before running the LOAD step) -----------------------------
BQ_PROJECT = "YOUR_GCP_PROJECT_ID"      # <-- set this
BQ_DATASET = "ecommerce_dw"
BQ_LOCATION = "US"
LOAD_TO_BQ = False                      # flip to True once project is set


# ===========================================================================
# STEP 1 — EXTRACT  (pull all 8 source tables from MySQL)
# ===========================================================================
def extract():
    url = (f"mysql+pymysql://{MYSQL['user']}:{MYSQL['password']}"
           f"@{MYSQL['host']}:{MYSQL['port']}/{MYSQL['db']}")
    eng = create_engine(url)
    t = {}
    t["customers"]   = pd.read_sql("SELECT * FROM olist_customers_dataset", eng)
    t["geolocation"] = pd.read_sql("SELECT * FROM olist_geolocation_dataset", eng)
    t["items"]       = pd.read_sql("SELECT * FROM olist_order_items_dataset", eng)
    t["payments"]    = pd.read_sql("SELECT * FROM olist_order_payments_dataset", eng)
    t["reviews"]     = pd.read_sql("SELECT * FROM olist_order_reviews_dataset", eng)
    t["orders"]      = pd.read_sql("SELECT * FROM olist_orders_dataset", eng)
    t["products"]    = pd.read_sql("SELECT * FROM olist_products_dataset", eng)
    t["sellers"]     = pd.read_sql("SELECT * FROM olist_sellers_dataset", eng)
    eng.dispose()
    for k, df in t.items():
        print(f"  extracted {k:12s} {len(df):>8,} rows x {df.shape[1]} cols")
    return t


# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------
def title_city(s):
    """Standardise city names: trim, Title Case, collapse whitespace."""
    return (s.astype("string").str.strip().str.title()
             .str.replace(r"\s+", " ", regex=True))


# ===========================================================================
# STEP 2 — TRANSFORM
# ===========================================================================
def transform(t):
    dims = {}

    # --- DimGeography (conformed) -----------------------------------------
    # Source geolocation has many rows per zip; collapse to ONE row per zip
    # prefix using the most common city/state and the mean lat/lng.
    geo = t["geolocation"].copy()
    geo["geolocation_city"] = title_city(geo["geolocation_city"])
    geo["geolocation_state"] = geo["geolocation_state"].astype("string").str.strip().str.upper()
    agg = (geo.groupby("geolocation_zip_code_prefix")
              .agg(city=("geolocation_city", lambda s: s.mode().iat[0] if not s.mode().empty else pd.NA),
                   state=("geolocation_state", lambda s: s.mode().iat[0] if not s.mode().empty else pd.NA),
                   lat=("geolocation_lat", "mean"),
                   lng=("geolocation_lng", "mean"))
              .reset_index()
              .rename(columns={"geolocation_zip_code_prefix": "zip_code_prefix"}))
    agg.insert(0, "geography_sk", range(1, len(agg) + 1))
    dims["DimGeography"] = agg
    zip2geo = dict(zip(agg["zip_code_prefix"], agg["geography_sk"]))

    # --- DimCustomer (grain = customer_unique_id) -------------------------
    cust = t["customers"].copy()
    cust["customer_city"] = title_city(cust["customer_city"])
    cust["customer_state"] = cust["customer_state"].astype("string").str.strip().str.upper()
    # one representative row per real customer (most frequent zip for that person)
    rep = (cust.sort_values("customer_id")
               .groupby("customer_unique_id")
               .agg(customer_zip_code_prefix=("customer_zip_code_prefix",
                        lambda s: s.mode().iat[0] if not s.mode().empty else s.iat[0]),
                    customer_city=("customer_city",
                        lambda s: s.mode().iat[0] if not s.mode().empty else s.iat[0]),
                    customer_state=("customer_state",
                        lambda s: s.mode().iat[0] if not s.mode().empty else s.iat[0]))
               .reset_index())
    rep.insert(0, "customer_sk", range(1, len(rep) + 1))
    rep["geography_sk"] = rep["customer_zip_code_prefix"].map(zip2geo)
    dims["DimCustomer"] = rep
    uid2csk = dict(zip(rep["customer_unique_id"], rep["customer_sk"]))
    # map source customer_id -> customer_unique_id -> customer_sk (for the fact join)
    cid2uid = dict(zip(cust["customer_id"], cust["customer_unique_id"]))

    # --- DimSeller --------------------------------------------------------
    sel = t["sellers"].copy()
    sel["seller_city"] = title_city(sel["seller_city"])
    sel["seller_state"] = sel["seller_state"].astype("string").str.strip().str.upper()
    sel = sel.drop_duplicates("seller_id").reset_index(drop=True)
    sel.insert(0, "seller_sk", range(1, len(sel) + 1))
    sel["geography_sk"] = sel["seller_zip_code_prefix"].map(zip2geo)
    dims["DimSeller"] = sel
    sid2ssk = dict(zip(sel["seller_id"], sel["seller_sk"]))

    # --- DimProduct -------------------------------------------------------
    prod = t["products"].copy().drop_duplicates("product_id").reset_index(drop=True)
    prod["product_category_name"] = (prod["product_category_name"]
                                      .fillna("unknown").replace("", "unknown"))
    prod.insert(0, "product_sk", range(1, len(prod) + 1))
    dims["DimProduct"] = prod
    pid2psk = dict(zip(prod["product_id"], prod["product_sk"]))

    # --- DimPayment (small lookup of payment types) -----------------------
    ptypes = sorted(t["payments"]["payment_type"].dropna().unique().tolist())
    dpay = pd.DataFrame({"payment_sk": range(1, len(ptypes) + 1),
                         "payment_type": ptypes})
    dims["DimPayment"] = dpay
    ptype2psk = dict(zip(dpay["payment_type"], dpay["payment_sk"]))

    # --- DimDate (built from every date that appears in orders) -----------
    orders = t["orders"].copy()
    date_cols = ["order_purchase_timestamp", "order_approved_at",
                 "order_delivered_carrier_date", "order_delivered_customer_date",
                 "order_estimated_delivery_date"]
    for c in date_cols:
        orders[c] = pd.to_datetime(orders[c], errors="coerce")
    all_dates = pd.to_datetime(pd.unique(orders[date_cols].values.ravel()))
    all_dates = pd.Series(all_dates).dropna().dt.normalize().drop_duplicates().sort_values()
    dd = pd.DataFrame({"date": all_dates})
    dd["date_sk"] = dd["date"].dt.strftime("%Y%m%d").astype(int)
    dd["year"] = dd["date"].dt.year
    dd["quarter"] = dd["date"].dt.quarter
    dd["month"] = dd["date"].dt.month
    dd["month_name"] = dd["date"].dt.strftime("%B")
    dd["day"] = dd["date"].dt.day
    dd["day_of_week"] = dd["date"].dt.dayofweek + 1
    dd["weekday_name"] = dd["date"].dt.strftime("%A")
    dd["is_weekend"] = dd["day_of_week"].isin([6, 7])
    dd["year_month"] = dd["date"].dt.strftime("%Y-%m")
    dims["DimDate"] = dd[["date_sk", "date", "year", "quarter", "month", "month_name",
                          "day", "day_of_week", "weekday_name", "is_weekend", "year_month"]]

    def to_sk(ts):
        return ts.dt.strftime("%Y%m%d")  # str; convert later, keep NaT -> NaN

    # --- FactSales (grain = order item) -----------------------------------
    items = t["items"].copy()
    fs = items.merge(orders[["order_id", "customer_id", "order_status",
                             "order_purchase_timestamp"]], on="order_id", how="left")
    fs["customer_sk"] = fs["customer_id"].map(cid2uid).map(uid2csk)
    fs["product_sk"] = fs["product_id"].map(pid2psk)
    fs["seller_sk"] = fs["seller_id"].map(sid2ssk)
    # customer's geography via their dim row
    csk2geo = dict(zip(rep["customer_sk"], rep["geography_sk"]))
    fs["customer_geography_sk"] = fs["customer_sk"].map(csk2geo)
    fs["purchase_date_sk"] = pd.to_datetime(fs["order_purchase_timestamp"],
                                            errors="coerce").dt.strftime("%Y%m%d")
    FactSales = fs[["order_id", "order_item_id", "purchase_date_sk", "customer_sk",
                    "product_sk", "seller_sk", "customer_geography_sk",
                    "order_status", "price", "freight_value"]].copy()

    # --- FactOrder (grain = order) ----------------------------------------
    # payments aggregated to order level (avoids item-grain double-count)
    pay = t["payments"].copy()
    pay_agg = (pay.groupby("order_id")
                  .agg(payment_value=("payment_value", "sum"),
                       max_installments=("payment_installments", "max"),
                       n_payments=("payment_sequential", "nunique"))
                  .reset_index())
    # dominant payment type (largest value) per order
    dom = (pay.sort_values("payment_value", ascending=False)
              .drop_duplicates("order_id")[["order_id", "payment_type"]]
              .rename(columns={"payment_type": "dominant_payment_type"}))
    pay_agg = pay_agg.merge(dom, on="order_id", how="left")

    # reviews: source has duplicates per order -> keep latest answer
    rev = t["reviews"].copy()
    rev["review_answer_timestamp"] = pd.to_datetime(rev["review_answer_timestamp"], errors="coerce")
    rev = (rev.sort_values("review_answer_timestamp")
              .drop_duplicates("order_id", keep="last")[["order_id", "review_score"]])

    fo = orders.copy()
    fo["customer_sk"] = fo["customer_id"].map(cid2uid).map(uid2csk)
    fo["customer_geography_sk"] = fo["customer_sk"].map(csk2geo)
    fo["purchase_date_sk"] = fo["order_purchase_timestamp"].dt.strftime("%Y%m%d")
    fo["delivery_days"] = (fo["order_delivered_customer_date"]
                           - fo["order_purchase_timestamp"]).dt.days
    fo["estimated_days"] = (fo["order_estimated_delivery_date"]
                            - fo["order_purchase_timestamp"]).dt.days
    fo["delivery_delay_days"] = (fo["order_delivered_customer_date"]
                                 - fo["order_estimated_delivery_date"]).dt.days
    fo = fo.merge(pay_agg, on="order_id", how="left").merge(rev, on="order_id", how="left")
    fo["payment_sk"] = fo["dominant_payment_type"].map(ptype2psk)
    FactOrder = fo[["order_id", "purchase_date_sk", "customer_sk",
                    "customer_geography_sk", "payment_sk", "order_status",
                    "payment_value", "max_installments", "n_payments",
                    "review_score", "delivery_days", "estimated_days",
                    "delivery_delay_days"]].copy()

    facts = {"FactSales": FactSales, "FactOrder": FactOrder}
    return dims, facts


# ===========================================================================
# STEP 3 — VALIDATE (data-quality gates — fail loud if a rule is violated)
# ===========================================================================
def validate(dims, facts):
    print("\n=== VALIDATION ===")
    ok = True

    # surrogate keys unique & non-null
    pk = {"DimDate": "date_sk", "DimCustomer": "customer_sk",
          "DimGeography": "geography_sk", "DimSeller": "seller_sk",
          "DimProduct": "product_sk", "DimPayment": "payment_sk"}
    for d, k in pk.items():
        df = dims[d]
        bad = df[k].duplicated().sum() + df[k].isna().sum()
        print(f"  {d:13s} PK {k:13s} dup+null={bad}")
        ok &= bad == 0

    # fact grain
    fs = facts["FactSales"]
    g = fs.duplicated(["order_id", "order_item_id"]).sum()
    print(f"  FactSales grain dup(order_id,order_item_id)={g}  rows={len(fs):,} (expect 112,650)")
    ok &= g == 0
    fo = facts["FactOrder"]
    g2 = fo.duplicated(["order_id"]).sum()
    print(f"  FactOrder grain dup(order_id)={g2}  rows={len(fo):,} (expect 99,441)")
    ok &= g2 == 0

    # referential integrity
    def ri(fact, col, dim, key):
        miss = set(fact[col].dropna()) - set(dims[dim][key])
        print(f"  RI {fact.attrs.get('name','fact')}.{col:22s}->{dim:12s} missing={len(miss)} null={fact[col].isna().sum()}")
        return len(miss) == 0
    fs.attrs["name"] = "FactSales"; fo.attrs["name"] = "FactOrder"
    ok &= ri(fs, "customer_sk", "DimCustomer", "customer_sk")
    ok &= ri(fs, "product_sk", "DimProduct", "product_sk")
    ok &= ri(fs, "seller_sk", "DimSeller", "seller_sk")
    ok &= ri(fo, "payment_sk", "DimPayment", "payment_sk")

    # additivity sanity: payment total should be order-grain, not inflated
    print(f"  SUM(FactOrder.payment_value) = {fo['payment_value'].sum():,.2f}  (was ~20.4M inflated; expect ~15.8M)")
    print(f"  SUM(FactSales.price+freight) = {(fs['price']+fs['freight_value']).sum():,.2f}")
    print("=== VALIDATION", "PASSED ===" if ok else "FAILED ===")
    return ok


# ===========================================================================
# STEP 4 — LOAD
# ===========================================================================
def load_csv(dims, facts):
    import os
    for name, df in {**dims, **facts}.items():
        path = os.path.join(OUT_DIR, f"{name}.csv")
        df.to_csv(path, index=False)
        print(f"  wrote {path}  ({len(df):,} rows)")


def load_bigquery(dims, facts):
    """Requires: pip install pandas-gbq google-cloud-bigquery
    Auth: `gcloud auth application-default login`  OR a service-account JSON
    in env var GOOGLE_APPLICATION_CREDENTIALS."""
    from google.cloud import bigquery
    client = bigquery.Client(project=BQ_PROJECT, location=BQ_LOCATION)
    ds_ref = bigquery.Dataset(f"{BQ_PROJECT}.{BQ_DATASET}")
    ds_ref.location = BQ_LOCATION
    client.create_dataset(ds_ref, exists_ok=True)
    for name, df in {**dims, **facts}.items():
        table_id = f"{BQ_PROJECT}.{BQ_DATASET}.{name}"
        job = client.load_table_from_dataframe(
            df, table_id,
            job_config=bigquery.LoadJobConfig(write_disposition="WRITE_TRUNCATE"))
        job.result()
        print(f"  loaded {table_id}  ({len(df):,} rows)")


# ===========================================================================
# MAIN
# ===========================================================================
if __name__ == "__main__":
    print("STEP 1: EXTRACT");  src = extract()
    print("STEP 2: TRANSFORM"); dims, facts = transform(src)
    print("STEP 3: VALIDATE");  validate(dims, facts)
    print("STEP 4: LOAD")
    if WRITE_CSV:
        load_csv(dims, facts)
    if LOAD_TO_BQ:
        load_bigquery(dims, facts)
    print("DONE.")
