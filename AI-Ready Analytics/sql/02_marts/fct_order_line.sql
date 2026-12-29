-- Grain: one current order line (order_id, line_id). Source is USD only.
-- Keep cancelled/pending lines for reconciliation, but never count them as revenue.
CREATE OR REPLACE VIEW ai_gold.fct_order_line AS
SELECT s.order_id, s.line_id, s.customer_id, s.order_date, m.month_start,
       c.region, c.segment, s.product_family, s.currency_code, s.line_status,
       s.gross_amount, s.discount_amount, s.return_amount,
       CASE WHEN s.line_status = 'COMPLETED' THEN s.gross_amount ELSE 0 END AS recognized_gross,
       CASE WHEN s.line_status = 'COMPLETED' THEN s.discount_amount ELSE 0 END AS recognized_discount,
       CASE WHEN s.line_status = 'COMPLETED' THEN s.return_amount ELSE 0 END AS recognized_return,
       CASE WHEN s.line_status = 'COMPLETED'
            THEN s.gross_amount - s.discount_amount - s.return_amount ELSE 0 END AS net_revenue,
       CASE WHEN s.line_status = 'COMPLETED' THEN 1 ELSE 0 END AS is_completed
FROM ai_silver.stg_order_lines s
JOIN ai_gold.dim_customer c ON c.customer_id = s.customer_id
JOIN ai_gold.dim_month m ON s.order_date >= m.month_start AND s.order_date < m.next_month_start;
