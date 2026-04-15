SELECT app_id, app_name, SUM(review_count) AS total_reviews
FROM read_parquet('data/gold/stream_metrics/*.parquet')
GROUP BY app_id, app_name
ORDER BY total_reviews DESC
LIMIT 20;
