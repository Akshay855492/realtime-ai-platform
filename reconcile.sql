SELECT to_char(paid_at AT TIME ZONE 'Asia/Kolkata', 'YYYY-MM-DD HH24:MI') AS minute,
       COUNT(*) AS orders, SUM(amount) AS revenue
FROM orders
WHERE status = 'PAID' AND paid_at IS NOT NULL
GROUP BY 1 ORDER BY 1;
