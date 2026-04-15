SELECT quality_passed, COUNT(*) AS runs
FROM pipeline_runs
GROUP BY quality_passed;
