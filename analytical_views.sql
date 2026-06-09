-- ============================================================================
-- Analytical Views — Brazilian E-Commerce DW (BigQuery)
-- Replace `PROJECT.ecommerce_dw` with your project + dataset.
-- These views are what Looker Studio (Data Studio) connects to.
-- ============================================================================

-- 1) Sales enriched at ITEM grain (for product / seller / geography analysis)
CREATE OR REPLACE VIEW `PROJECT.ecommerce_dw.vw_sales_enriched` AS
SELECT
  fs.order_id,
  fs.order_item_id,
  d.date            AS purchase_date,
  d.year, d.quarter, d.month, d.month_name, d.year_month, d.weekday_name, d.is_weekend,
  p.product_category_name,
  s.seller_id, s.seller_state, s.seller_city,
  g.state           AS customer_state,
  g.city            AS customer_city,
  fs.order_status,
  fs.price,
  fs.freight_value,
  (fs.price + fs.freight_value) AS item_revenue
FROM `PROJECT.ecommerce_dw.FactSales` fs
LEFT JOIN `PROJECT.ecommerce_dw.DimDate`      d ON fs.purchase_date_sk = d.date_sk
LEFT JOIN `PROJECT.ecommerce_dw.DimProduct`   p ON fs.product_sk       = p.product_sk
LEFT JOIN `PROJECT.ecommerce_dw.DimSeller`    s ON fs.seller_sk        = s.seller_sk
LEFT JOIN `PROJECT.ecommerce_dw.DimGeography` g ON fs.customer_geography_sk = g.geography_sk;

-- 2) Order-level view (for revenue, payment, review, delivery KPIs — NO double count)
CREATE OR REPLACE VIEW `PROJECT.ecommerce_dw.vw_order_enriched` AS
SELECT
  fo.order_id,
  d.date AS purchase_date, d.year, d.quarter, d.month, d.month_name, d.year_month,
  g.state AS customer_state, g.city AS customer_city,
  pay.payment_type AS dominant_payment_type,
  fo.order_status,
  fo.payment_value,
  fo.max_installments,
  fo.review_score,
  fo.delivery_days,
  fo.delivery_delay_days,
  CASE WHEN fo.delivery_delay_days > 0 THEN 1 ELSE 0 END AS is_late
FROM `PROJECT.ecommerce_dw.FactOrder` fo
LEFT JOIN `PROJECT.ecommerce_dw.DimDate`      d   ON fo.purchase_date_sk = d.date_sk
LEFT JOIN `PROJECT.ecommerce_dw.DimGeography` g   ON fo.customer_geography_sk = g.geography_sk
LEFT JOIN `PROJECT.ecommerce_dw.DimPayment`   pay ON fo.payment_sk = pay.payment_sk;

-- 3) KPI scorecards (single-row) ---------------------------------------------
CREATE OR REPLACE VIEW `PROJECT.ecommerce_dw.vw_kpi_summary` AS
SELECT
  (SELECT ROUND(SUM(payment_value),2) FROM `PROJECT.ecommerce_dw.FactOrder`)            AS total_revenue,
  (SELECT COUNT(DISTINCT order_id)    FROM `PROJECT.ecommerce_dw.FactOrder`)            AS total_orders,
  (SELECT ROUND(AVG(payment_value),2) FROM `PROJECT.ecommerce_dw.FactOrder`)            AS avg_order_value,
  (SELECT ROUND(AVG(review_score),2)  FROM `PROJECT.ecommerce_dw.FactOrder` WHERE review_score IS NOT NULL) AS avg_review_score,
  (SELECT ROUND(AVG(delivery_days),1) FROM `PROJECT.ecommerce_dw.FactOrder` WHERE delivery_days IS NOT NULL) AS avg_delivery_days,
  (SELECT ROUND(100*AVG(CASE WHEN delivery_delay_days>0 THEN 1.0 ELSE 0 END),1)
        FROM `PROJECT.ecommerce_dw.FactOrder` WHERE delivery_delay_days IS NOT NULL)    AS pct_late_deliveries;

-- 4) Monthly revenue trend
CREATE OR REPLACE VIEW `PROJECT.ecommerce_dw.vw_monthly_revenue` AS
SELECT year_month, ROUND(SUM(payment_value),2) AS revenue, COUNT(*) AS orders
FROM `PROJECT.ecommerce_dw.vw_order_enriched`
GROUP BY year_month ORDER BY year_month;

-- 5) Top product categories by revenue
CREATE OR REPLACE VIEW `PROJECT.ecommerce_dw.vw_top_categories` AS
SELECT product_category_name,
       ROUND(SUM(item_revenue),2) AS revenue,
       COUNT(*) AS items_sold
FROM `PROJECT.ecommerce_dw.vw_sales_enriched`
GROUP BY product_category_name ORDER BY revenue DESC;

-- 6) Revenue by customer state (for the geo map)
CREATE OR REPLACE VIEW `PROJECT.ecommerce_dw.vw_revenue_by_state` AS
SELECT customer_state, ROUND(SUM(payment_value),2) AS revenue, COUNT(*) AS orders
FROM `PROJECT.ecommerce_dw.vw_order_enriched`
GROUP BY customer_state ORDER BY revenue DESC;

-- 7) Payment-type mix
CREATE OR REPLACE VIEW `PROJECT.ecommerce_dw.vw_payment_mix` AS
SELECT dominant_payment_type,
       COUNT(*) AS orders,
       ROUND(SUM(payment_value),2) AS revenue,
       ROUND(AVG(max_installments),1) AS avg_installments
FROM `PROJECT.ecommerce_dw.vw_order_enriched`
GROUP BY dominant_payment_type ORDER BY revenue DESC;
