-- Daily performance (SGD)
SELECT * FROM retail_etl.daily_sales ORDER BY order_date;

-- Category revenue and order counts
SELECT category,
       COUNT(*) AS completed_orders,
       SUM(net_sales) AS revenue_sgd
FROM retail_etl.orders
WHERE status = 'completed'
GROUP BY category
ORDER BY revenue_sgd DESC;

-- Data quality: rejected rows by reason(s)
SELECT reject_reason, COUNT(*) AS rejected_rows
FROM retail_etl.quarantine
GROUP BY reject_reason
ORDER BY rejected_rows DESC, reject_reason;
