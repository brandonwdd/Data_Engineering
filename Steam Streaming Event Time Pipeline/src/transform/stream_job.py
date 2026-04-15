import yaml
from pathlib import Path
import json
import time
from pyspark.sql import SparkSession, functions as F


def main() -> None:
    start_ts = time.perf_counter()
    with open("configs/pipeline.yaml", "r", encoding="utf-8") as f:
        cfg = yaml.safe_load(f)
    Path("logs").mkdir(parents=True, exist_ok=True)

    spark = SparkSession.builder.master("local[*]").appName(cfg["app_name"]).getOrCreate()
    raw_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", cfg["kafka"]["bootstrap_servers"])
        .option("subscribe", cfg["kafka"]["topic"])
        .option("startingOffsets", "latest")
        .load()
    )
    parsed = (
        raw_stream.selectExpr("CAST(value AS STRING) AS value")
        .select(
            F.from_json(
                "value",
                "event_id STRING, app_id LONG, app_name STRING, review_score DOUBLE, review_votes LONG, event_time STRING, is_late_event BOOLEAN",
            ).alias("json")
        )
        .select("json.*")
        .withColumn("event_time", F.to_timestamp("event_time"))
        .withWatermark("event_time", cfg["stream"]["watermark"])
        .dropDuplicates(["event_id"])
    )

    metrics = (
        parsed.groupBy(F.window("event_time", cfg["stream"]["window"]), "app_id", "app_name")
        .agg(
            F.count("*").alias("review_count"),
            F.avg("review_score").alias("avg_score"),
            F.sum("review_votes").alias("total_votes"),
            F.sum(F.when(F.col("is_late_event"), F.lit(1)).otherwise(F.lit(0))).alias("late_event_count"),
        )
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "app_id",
            "app_name",
            "review_count",
            "avg_score",
            "total_votes",
            "late_event_count",
        )
    )

    query = (
        metrics.writeStream.format("parquet")
        .outputMode("append")
        .option("path", cfg["paths"]["output_dir"])
        .option("checkpointLocation", cfg["paths"]["checkpoint_dir"])
        .start()
    )
    query.awaitTermination()
    spark.stop()

    run_metrics = {
        "status": "terminated",
        "duration_seconds": round(time.perf_counter() - start_ts, 3),
        "watermark": cfg["stream"]["watermark"],
        "window": cfg["stream"]["window"],
    }
    with open(cfg["paths"]["run_metrics_path"], "w", encoding="utf-8") as f:
        json.dump(run_metrics, f, ensure_ascii=False, indent=2)


if __name__ == "__main__":
    main()
