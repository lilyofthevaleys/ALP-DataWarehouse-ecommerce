# End-to-End ETL, Data Warehouse Modeling, and Dashboard Development
### using BigQuery and Google Data Studio (Looker Studio)

*This document has been prepared to fulfill AFL 3 and ALP requirements for the Data Warehouse 2025-2 course.*

**By:**
- `[Your NIM]` – `[Your Name]`
- `[Your NIM]` – `[Your Name]`
- `[Your NIM]` – `[Your Name]`
- `[Your NIM]` – `[Your Name]`

Universitas Ciputra Surabaya — 2026

> **Scenario:** 03 – E-commerce (Brazilian / Olist dataset)

---

## 1. Data Source Understanding

### 1.1 Source tables
All data was extracted from a single MySQL database, `brazilian_ecommerce`
(host `103.103.138.170:3306`). It contains eight operational tables:

| # | Source table | Rows | Description |
|---|---|---|---|
| 1 | `olist_customers_dataset` | 99,441 | One record per *order-customer*. `customer_id` is per-order; `customer_unique_id` identifies the real person. |
| 2 | `olist_geolocation_dataset` | 1,000,163 | Latitude/longitude points per zip-code prefix, with city and state. |
| 3 | `olist_order_items_dataset` | 112,650 | One row per item within an order. Holds price and freight. |
| 4 | `olist_order_payments_dataset` | 103,886 | Payment installments per order (an order may have several payment rows). |
| 5 | `olist_order_reviews_dataset` | 147,916 | Customer satisfaction reviews (1–5 score) linked to an order. |
| 6 | `olist_orders_dataset` | 99,441 | The order header: status and the purchase/approval/delivery timestamps. |
| 7 | `olist_products_dataset` | 32,951 | Product attributes: category, dimensions, weight. |
| 8 | `olist_sellers_dataset` | 3,095 | Seller location data. |

### 1.2 Important columns
- **Keys:** `order_id`, `order_item_id`, `customer_id`, `customer_unique_id`, `product_id`, `seller_id`, `*_zip_code_prefix`.
- **Measures:** `price`, `freight_value` (item grain); `payment_value`, `payment_installments` (order grain); `review_score`.
- **Dates:** `order_purchase_timestamp`, `order_approved_at`, `order_delivered_carrier_date`, `order_delivered_customer_date`, `order_estimated_delivery_date`.

### 1.3 Data quality issues identified
| Issue | Evidence | Treatment |
|---|---|---|
| **Customer duplication** | `customer_unique_id` repeats across rows (same person, multiple `customer_id` / zip codes). | Deduplicated to **one row per `customer_unique_id`** (96,096 real customers) in `DimCustomer`. |
| **Review duplication** | 147,916 reviews > 99,441 orders — some orders have multiple reviews. | Kept the **latest** review per order (by answer timestamp). |
| **Geolocation fan-out** | ~1M rows, many lat/lng per zip prefix. | Collapsed to **one row per zip prefix** (modal city/state, mean lat/lng) → conformed `DimGeography`. |
| **Payment grain mismatch** | Multiple payment rows per order. | Aggregated to order grain (total value, max installments, dominant type) → stored on `FactOrder`, **not** the item fact. |
| **Missing values** | Null `product_category_name`; null delivery dates for undelivered orders; null payment on 1 order; `payment_type = not_defined` on 3 orders. | Categories filled with `"unknown"`; delivery metrics left null (genuinely unknown); flagged in load. |
| **Inconsistent text** | City names in mixed case / spacing. | Standardised to Title Case; state codes upper-cased. |

### 1.4 Relationships between tables
```
customers (customer_id) ──< orders (order_id) ──< order_items >── products
                                   │                      └────── sellers
                                   ├──< order_payments
                                   └──< order_reviews
customers.zip_prefix ─┐
sellers.zip_prefix   ─┴── geolocation.zip_code_prefix
```
- `orders` is the hub: each order belongs to one customer and contains one-or-more items.
- Each item references one product and one seller.
- Payments and reviews attach to the order. Geolocation joins to customer and seller via zip prefix.

### 1.5 Business process represented
The data represents the **online retail order-to-delivery process** of a Brazilian
marketplace: a customer places an order, pays (often in installments), the order is
fulfilled by one or more sellers and shipped, delivered, and finally reviewed. The
analytical questions this supports: *How much revenue, from where, through which payment
methods, for which product categories, and how well are we delivering and satisfying
customers?*

---

## 2. Dimensional Model Design

We implemented a **Kimball star schema** with **two fact tables at different grains** and
six conformed dimensions. Two facts are required because revenue/payment/review/delivery
facts occur at the **order** grain, while price/freight occur at the **order-item** grain —
mixing them in one table would double-count revenue.

### 2.1 Grain
- **FactSales** — *one row per order item* (112,650 rows).
- **FactOrder** — *one row per order* (99,441 rows).

### 2.2 Schema

**Dimensions**
| Dimension | Grain | Key | Notable attributes |
|---|---|---|---|
| `DimDate` | one day | `date_sk` (YYYYMMDD) | year, quarter, month, weekday, is_weekend |
| `DimCustomer` | customer_unique_id | `customer_sk` | city, state, zip, geography_sk |
| `DimGeography` | zip prefix | `geography_sk` | city, state, lat, lng (conformed; shared by customer + seller) |
| `DimSeller` | seller_id | `seller_sk` | city, state, geography_sk |
| `DimProduct` | product_id | `product_sk` | category, weight, dimensions |
| `DimPayment` | payment type | `payment_sk` | payment_type |

**Facts**
| Fact | Foreign keys | Measures |
|---|---|---|
| `FactSales` | purchase_date_sk, customer_sk, product_sk, seller_sk, customer_geography_sk | price, freight_value |
| `FactOrder` | purchase_date_sk, customer_sk, customer_geography_sk, payment_sk | payment_value, max_installments, n_payments, review_score, delivery_days, delivery_delay_days |

### 2.3 Star schema diagram
`[INSERT DIAGRAM: star schema — FactSales & FactOrder in the centre, the six dimensions around them. Can be drawn in draw.io or screenshotted from BigQuery's table list.]`

---

## 3. ETL Pipeline Design

The pipeline was implemented in Python (`etl_ecommerce.py`, runnable as a Colab notebook)
with four stages: Extract → Transform → Validate → Load.

### 3.1 Extraction
- Connected to MySQL via SQLAlchemy + PyMySQL (`mysql+pymysql://…@103.103.138.170:3306/brazilian_ecommerce`).
- Full extract of all eight tables into pandas DataFrames.

`[INSERT SCREENSHOT: extraction step output — the "extracted … rows" log.]`

*Captured output (fallback evidence):*
```
extracted customers      99,441 rows x 5 cols
extracted geolocation  1,000,163 rows x 5 cols
extracted items         112,650 rows x 7 cols
extracted payments      103,886 rows x 5 cols
extracted reviews       147,916 rows x 7 cols
extracted orders         99,441 rows x 8 cols
extracted products       32,951 rows x 9 cols
extracted sellers         3,095 rows x 4 cols
```

### 3.2 Transformation
- **Surrogate keys** generated for every dimension (`*_sk`).
- **Deduplication:** customers collapsed to one row per `customer_unique_id`; reviews reduced to the latest per order; sellers/products de-duplicated on natural key.
- **Conformed geography:** ~1M geolocation rows aggregated to one row per zip prefix (modal city/state, mean lat/lng).
- **Standardisation:** city names → Title Case; state codes → uppercase; all timestamps parsed to datetime; date surrogate keys as `YYYYMMDD`.
- **Currency/measures:** price and freight kept at item grain (additive); payment aggregated to order grain to prevent double-counting.
- **Missing values:** null product categories → `"unknown"`; undelivered-order date metrics left null.
- **Derived measures:** `delivery_days`, `estimated_days`, `delivery_delay_days`, `is_late`.

`[INSERT SCREENSHOT: a before/after of one transform, e.g. duplicate customer count before vs. after.]`

### 3.3 Validation (data-quality gates)
The script asserts, and all passed:
- All surrogate keys unique and non-null.
- FactSales grain = exactly **112,650** (no fan-out); FactOrder grain = **99,441**.
- Referential integrity: zero orphan foreign keys.
- Revenue additivity: `SUM(payment_value)` = **R$ 16,008,872** at order grain (vs. an inflated ~R$ 20.4M if computed naïvely at item grain — the bug this model avoids).

`[INSERT SCREENSHOT: the "=== VALIDATION PASSED ===" output.]`

*Captured output (fallback evidence):*
```
=== VALIDATION ===
  DimDate       PK date_sk       dup+null=0
  DimCustomer   PK customer_sk   dup+null=0
  DimGeography  PK geography_sk  dup+null=0
  DimSeller     PK seller_sk     dup+null=0
  DimProduct    PK product_sk    dup+null=0
  DimPayment    PK payment_sk    dup+null=0
  FactSales grain dup(order_id,order_item_id)=0  rows=112,650 (expect 112,650)
  FactOrder grain dup(order_id)=0  rows=99,441 (expect 99,441)
  RI FactSales.customer_sk -> DimCustomer  missing=0 null=0
  RI FactSales.product_sk  -> DimProduct   missing=0 null=0
  RI FactSales.seller_sk   -> DimSeller    missing=0 null=0
  RI FactOrder.payment_sk  -> DimPayment   missing=0 null=1
  SUM(FactOrder.payment_value) = 16,008,872.12   (correct; naïve item-grain sum would be ~20.4M)
  SUM(FactSales.price+freight) = 15,843,553.24
=== VALIDATION PASSED ===
```

### 3.4 Load
- Written to CSV, then loaded to BigQuery (`google-cloud-bigquery`,
  `load_table_from_dataframe`, `WRITE_TRUNCATE`) into dataset `ecommerce_dw`.

`[INSERT SCREENSHOT: the "ALL TABLES LOADED" output with row counts.]`

*Captured output (fallback evidence):*
```
dataset olist-dw-498413.ecommerce_dw ready
  loaded DimDate            715 rows  11 cols
  loaded DimCustomer     96,096 rows   6 cols
  loaded DimGeography    19,015 rows   6 cols
  loaded DimSeller        3,095 rows   6 cols
  loaded DimProduct      32,951 rows  10 cols
  loaded DimPayment           5 rows   2 cols
  loaded FactSales      112,650 rows  10 cols
  loaded FactOrder       99,441 rows  13 cols
ALL TABLES LOADED
```

---

## 4. Data Warehouse Implementation in BigQuery

### 4.1 Structure
Project `olist-dw-498413`, dataset `ecommerce_dw`, containing 8 tables and 7 views.

| Table | Rows |
|---|---|
| DimDate | 715 |
| DimCustomer | 96,096 |
| DimGeography | 19,015 |
| DimSeller | 3,095 |
| DimProduct | 32,951 |
| DimPayment | 5 |
| FactSales | 112,650 |
| FactOrder | 99,441 |

`[INSERT SCREENSHOT: BigQuery Explorer panel showing the dataset with all 8 tables + 7 views.]`
`[INSERT SCREENSHOT: the schema of FactSales and/or FactOrder (Schema tab).]`

### 4.2 Analytical views
Seven views (`analytical_views.sql`) shape the data for the dashboard:

| View | Purpose |
|---|---|
| `vw_sales_enriched` | Item-grain sales joined to product/seller/geography/date — category & item analysis. |
| `vw_order_enriched` | Order-grain orders joined to date/geography/payment — revenue, review, delivery KPIs. |
| `vw_kpi_summary` | Single-row scorecard metrics. |
| `vw_monthly_revenue` | Revenue and order count per month. |
| `vw_top_categories` | Categories ranked by revenue. |
| `vw_revenue_by_state` | Revenue and orders per customer state. |
| `vw_payment_mix` | Orders, revenue, avg installments per payment type. |

`[INSERT SCREENSHOT: result of e.g. SELECT * FROM ecommerce_dw.vw_kpi_summary.]`

*Captured output (fallback evidence):*

`vw_kpi_summary`
```
total_revenue        16,008,872.12
total_orders                99,441
avg_order_value             160.99
avg_review_score              4.08
avg_delivery_days             12.1
pct_late_deliveries            6.8
```

`vw_top_categories` (top 5)
```
product_category_name      revenue     items_sold
beleza_saude            1,441,248.07         9,670
relogios_presentes      1,305,541.61         5,991
cama_mesa_banho         1,241,681.72        11,115
esporte_lazer           1,156,656.48         8,641
informatica_acessorios  1,059,272.40         7,827
```

`vw_revenue_by_state` (top 5)
```
customer_state     revenue    orders
SP             6,000,334.82    41,750
RJ             2,142,475.81    12,841
MG             1,870,615.29    11,622
RS               890,440.29     5,460
PR               809,761.52     5,036
```

`vw_payment_mix`
```
dominant_payment_type   orders       revenue    avg_installments
credit_card             74,975  12,542,527.15                 3.6
boleto                  19,784   2,869,361.27                 1.0
voucher                  3,151     379,043.91                 1.1
debit_card               1,527     217,939.79                 1.0
not_defined                  3           0.00                 1.0
```

---

## 5. Dashboard Development in Looker Studio

`[INSERT LINK: Looker Studio dashboard share link]`
`[INSERT SCREENSHOT: full dashboard]`

### 5.1 Dashboard goals
Give the business a single view answering: **how much are we selling, where, through which
payment methods, in which categories, and how well are we delivering and satisfying
customers** — all filterable by time period and region.

### 5.2 Components
**Four KPI scorecards:** Total Revenue, Total Orders, Average Review Score, Average Delivery Days.

**Four visualizations:**
1. **Revenue trend (time series)** — `payment_value` over `purchase_date`.
2. **Top product categories (bar)** — `item_revenue` by `product_category_name`.
3. **Revenue by state (geo map)** — `payment_value` by `customer_state`.
4. **Payment mix (donut)** — `payment_value` by `dominant_payment_type`.

**Two interactive controls:** a date-range control and a `customer_state` drop-down — both
filter every chart on the page.

### 5.3 Business insights
- **Revenue:** R$ 16.0M across 99,441 orders; average order value **R$ 160.99**.
- **Geographic concentration:** **São Paulo alone = R$ 6.0M (≈37%)**, roughly 3× Rio de Janeiro (R$ 2.1M) — the business is heavily Southeast-skewed, suggesting expansion or logistics-investment opportunities elsewhere.
- **Payment behaviour:** **credit card drives 75% of orders** (R$ 12.5M, avg 3.6 installments); boleto is a meaningful second at R$ 2.9M. Installment-friendly credit is core to the model.
- **Product mix:** **health & beauty** leads (R$ 1.44M), followed by watches/gifts and bed/bath — top categories are fairly even, indicating a broad catalogue rather than a single hero category.
- **Operations:** average delivery **12.1 days** with only **6.8% late** vs. estimate, and an average review of **4.08/5** — delivery performance and satisfaction are solid.
- **Trend:** orders grew from near-zero in late 2016 to ~R$ 1M/month by mid-2018; the sharp drop after Aug-2018 is the **dataset cut-off**, not a real decline.

---

## Appendix

1. **Assignment of responsibilities**
   - `[Name]` — `[e.g. ETL / data modeling]`
   - `[Name]` — `[e.g. BigQuery implementation]`
   - `[Name]` — `[e.g. Looker Studio dashboard]`
   - `[Name]` — `[e.g. report & presentation]`
2. **Python Notebook (ETL):** `[INSERT LINK: Google Colab notebook of etl_ecommerce.py]`
3. **AI conversation history:** `[INSERT LINK: this Claude conversation]`
4. **Looker Studio dashboard:** `[INSERT LINK]`
