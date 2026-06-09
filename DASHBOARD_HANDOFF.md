# Dashboard Handoff — Olist E-Commerce DW (Looker Studio)

Everything you need to build the dashboard. The data warehouse is already built and
live in BigQuery; your job is only the Looker Studio dashboard + screenshots + share link.

---

## 0. What you need before starting

1. **A Google account** (your own gmail is fine).
2. **Read access to the BigQuery project** — the project owner (Charlene) must grant this:
   - Owner goes to: `console.cloud.google.com/iam-admin/iam?project=olist-dw-498413`
   - Click **+ GRANT ACCESS** → New principals: *your gmail address*
   - Roles: **BigQuery Data Viewer** + **BigQuery Job User** → Save.
   - (Without this, Looker Studio shows "you do not have access" when connecting.)
3. That's it — no SQL, no Python needed. Everything is pre-built.

---

## 1. The data (already built — do NOT modify)

- **Project:** `olist-dw-498413`
- **Dataset:** `ecommerce_dw`
- **Connect to these 2 views** (they carry everything; using them makes the filters work):

### View `vw_order_enriched` (one row per order — use for revenue, payment, review, delivery)
| Field | Meaning |
|---|---|
| `order_id` | order identifier |
| `purchase_date`, `year`, `quarter`, `month`, `month_name`, `year_month` | when the order was placed |
| `customer_state`, `customer_city` | customer location |
| `dominant_payment_type` | main payment method (credit_card, boleto, …) |
| `order_status` | delivered, shipped, canceled, … |
| `payment_value` | order total (R$) — **the revenue measure** |
| `max_installments` | installments chosen |
| `review_score` | 1–5 customer rating |
| `delivery_days` | days from purchase to delivery |
| `delivery_delay_days`, `is_late` | delivery vs. estimate |

### View `vw_sales_enriched` (one row per order **item** — use for product/category analysis)
| Field | Meaning |
|---|---|
| `product_category_name` | product category (Portuguese) |
| `seller_state`, `seller_city` | seller location |
| `customer_state`, `customer_city` | customer location |
| `purchase_date`, `year_month`, `weekday_name`, `is_weekend` | time |
| `price`, `freight_value` | item price / shipping |
| `item_revenue` | price + freight — **item-level revenue measure** |

> Why two views: revenue lives at the **order** level (`vw_order_enriched`); product
> categories live at the **item** level (`vw_sales_enriched`). Don't sum `payment_value`
> in the item view — it would double-count.

---

## 2. Build steps (Looker Studio)

Go to **lookerstudio.google.com** → **Create → Report** → add data → **BigQuery** →
project `olist-dw-498413` → dataset `ecommerce_dw` → add **`vw_order_enriched`**, then
**Add data** again → **`vw_sales_enriched`**.

### 2a. Four KPI scorecards  (Add a chart → Scorecard)
| Scorecard | Source | Metric | Aggregation |
|---|---|---|---|
| Total Revenue | vw_order_enriched | `payment_value` | **Sum** |
| Total Orders | vw_order_enriched | `order_id` | **Count Distinct** |
| Avg Review Score | vw_order_enriched | `review_score` | **Average** |
| Avg Delivery Days | vw_order_enriched | `delivery_days` | **Average** |

### 2b. Four charts
1. **Time series** — source `vw_order_enriched`; Dimension `purchase_date`; Metric `payment_value` (Sum). → revenue over time.
2. **Bar chart** — source `vw_sales_enriched`; Dimension `product_category_name`; Metric `item_revenue` (Sum); sort Descending; show 10 bars. → top categories.
3. **Geo chart** — source `vw_order_enriched`; Dimension `customer_state` (set field Type → Geo → Region, Zoom area = Brazil); Metric `payment_value` (Sum).
   *If the map won't render the 2-letter state codes, just use a **Bar chart** instead (same dimension/metric, top 10).*
4. **Pie/Donut** — source `vw_order_enriched`; Dimension `dominant_payment_type`; Metric `payment_value` (Sum). → payment mix.

### 2c. Two interactive controls
1. **Date range control** — bind to `purchase_date`.
2. **Drop-down list** — Control field: `customer_state`.
Test: pick a state in the dropdown — every chart and KPI should update.

---

## 3. Sanity check (your numbers should match these on the full, unfiltered view)
- Total Revenue ≈ **R$ 16,008,872**
- Total Orders = **99,441**
- Avg Review Score ≈ **4.08**
- Avg Delivery Days ≈ **12.1**
- Top category = **beleza_saude** (health & beauty)
- Top state = **SP** (São Paulo, ~R$ 6.0M)
- Top payment = **credit_card** (75% of orders)

If your totals are wildly higher (e.g. revenue ~20M), you accidentally summed
`payment_value` from the item view — switch that chart to `vw_order_enriched`.

---

## 4. Deliverables (send back to the team)
1. **Share link:** top-right **Share → General access → "Anyone with the link → Viewer"** → copy link. (Goes in report Appendix #4.)
2. **Screenshot** of the finished dashboard (for report Section 5).
3. (Optional) one-line note of anything you changed from this spec.
