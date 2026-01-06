SELECT
  d.City,
  p.Category,
  SUM(f.NetPrice) AS total_sales,
  COUNT(DISTINCT f.Sale_ID) AS total_orders
FROM tvs_gold.fact_sales f
JOIN `tvs_gold.dim_dealers` d
  ON f.dealer_ID = d.dealer_ID
 AND d.is_current = TRUE
JOIN tvs_gold.dim_products p
  ON f.Product_ID = p.Product_ID
 AND p.is_current = TRUE
GROUP BY
  d.City,
  p.Category