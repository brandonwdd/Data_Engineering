import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import time

import duckdb
import yaml
from pyspark.sql import SparkSession, functions as F


def main(config_path: str) -> None:
    start_ts = time.perf_counter()
    with open(config_path, "r", encoding="utf-8") as f:
        cfg = yaml.safe_load(f)

    p = cfg["paths"]
    q = cfg["quality"]
    for d in (p["bronze_dir"], p["silver_dir"], p["gold_dir"], "logs"):
        Path(d).mkdir(parents=True, exist_ok=True)

    # Keep local Spark writes less fragmented to reduce noisy memory/writer warnings.
    target_partitions = 4
    spark = (
        SparkSession.builder.master("local[*]")
        .appName(cfg["app_name"])
        .config("spark.sql.shuffle.partitions", str(target_partitions))
        .config("spark.default.parallelism", str(target_partitions))
        .getOrCreate()
    )

    ratings_raw = spark.read.option("header", True).csv(p["ratings_csv"])
    movies_raw = spark.read.option("header", True).csv(p["movies_csv"])
    ratings_raw_count = ratings_raw.count()
    movies_raw_count = movies_raw.count()
    raw_null_rating_count = ratings_raw.filter(F.col("Rating").isNull()).count()
    raw_null_rating_ratio = (raw_null_rating_count / ratings_raw_count) if ratings_raw_count else 0.0
    ratings_raw.coalesce(target_partitions).write.mode("overwrite").parquet(f"{p['bronze_dir']}/ratings.parquet")
    movies_raw.coalesce(target_partitions).write.mode("overwrite").parquet(f"{p['bronze_dir']}/movies.parquet")

    ratings_clean = (
        ratings_raw.withColumn("user_id", F.col("User_ID").cast("long"))
        .withColumn("movie_id", F.col("Movie_ID").cast("long"))
        .withColumn("rating", F.col("Rating").cast("double"))
        .dropna(subset=["user_id", "movie_id", "rating"])
        .filter((F.col("rating") >= q["rating_min"]) & (F.col("rating") <= q["rating_max"]))
        .dropDuplicates(["user_id", "movie_id", "rating"])
        .select("user_id", "movie_id", "rating")
    )
    movies_clean = (
        movies_raw.withColumn("movie_id", F.col("Movie_ID").cast("long"))
        .withColumn("year", F.col("Year").cast("int"))
        .withColumn("name", F.col("Name").cast("string"))
        .dropna(subset=["movie_id", "name"])
        .dropDuplicates(["movie_id"])
        .select("movie_id", "name", "year")
    )
    ratings_clean_count = ratings_clean.count()
    movies_clean_count = movies_clean.count()
    clean_to_raw_ratio = (ratings_clean_count / ratings_raw_count) if ratings_raw_count else 0.0
    invalid_clean_rating_count = ratings_clean.filter(
        (F.col("rating") < q["rating_min"]) | (F.col("rating") > q["rating_max"])
    ).count()
    ratings_clean.coalesce(target_partitions).write.mode("overwrite").parquet(f"{p['silver_dir']}/ratings_clean.parquet")
    movies_clean.coalesce(target_partitions).write.mode("overwrite").parquet(f"{p['silver_dir']}/movies_clean.parquet")

    top_movies = (
        ratings_clean.join(movies_clean, on="movie_id", how="left")
        .groupBy("movie_id")
        .agg(F.avg("rating").alias("avg_rating"), F.count("*").alias("rating_count"))
        .orderBy(F.desc("avg_rating"), F.desc("rating_count"))
    )
    user_activity = ratings_clean.groupBy("user_id").agg(F.count("*").alias("total_ratings"))
    top_movies_count = top_movies.count()
    user_activity_count = user_activity.count()
    top_movies.coalesce(target_partitions).write.mode("overwrite").parquet(f"{p['gold_dir']}/top_movies.parquet")
    user_activity.coalesce(target_partitions).write.mode("overwrite").parquet(f"{p['gold_dir']}/user_activity.parquet")
    spark.stop()

    con = duckdb.connect(p["duckdb_path"])
    # Spark writes parquet datasets as directories; read with wildcard to match part files reliably.
    top_movies_parquet_glob = f"{p['gold_dir']}/top_movies.parquet/*.parquet"
    user_activity_parquet_glob = f"{p['gold_dir']}/user_activity.parquet/*.parquet"
    con.execute(
        f"CREATE OR REPLACE TABLE top_movies AS SELECT * FROM read_parquet('{top_movies_parquet_glob}')"
    )
    con.execute(
        f"CREATE OR REPLACE TABLE user_activity AS SELECT * FROM read_parquet('{user_activity_parquet_glob}')"
    )
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS pipeline_runs(
            run_id BIGINT,
            status VARCHAR,
            ratings_raw BIGINT,
            movies_raw BIGINT,
            ratings_clean BIGINT,
            movies_clean BIGINT,
            top_movies BIGINT,
            user_activity BIGINT,
            duplicate_removed BIGINT,
            duration_seconds DOUBLE
        )
        """
    )
    run_id = con.execute("SELECT COALESCE(MAX(run_id), 0) + 1 FROM pipeline_runs").fetchone()[0]
    duplicate_removed = ratings_raw_count - ratings_clean_count
    quality_checks = {
        "rating_range_enforced": invalid_clean_rating_count == 0,
        "null_rating_ratio_ok": raw_null_rating_ratio <= q["max_null_rating_ratio"],
        "clean_to_raw_ratio_ok": clean_to_raw_ratio >= q["min_clean_to_raw_ratio"],
    }
    quality_passed = all(quality_checks.values())
    run_status = "success" if quality_passed else "failed_quality"
    con.execute(
        "INSERT INTO pipeline_runs VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        [
            int(run_id),
            run_status,
            int(ratings_raw_count),
            int(movies_raw_count),
            int(ratings_clean_count),
            int(movies_clean_count),
            int(top_movies_count),
            int(user_activity_count),
            int(duplicate_removed),
            float(time.perf_counter() - start_ts),
        ],
    )
    con.close()

    perf_report = {
        "run_at": datetime.now(timezone.utc).isoformat(),
        "status": run_status,
        "duration_seconds": round(time.perf_counter() - start_ts, 3),
        "counts": {
            "ratings_raw": int(ratings_raw_count),
            "ratings_clean": int(ratings_clean_count),
            "movies_raw": int(movies_raw_count),
            "movies_clean": int(movies_clean_count),
            "top_movies": int(top_movies_count),
            "user_activity": int(user_activity_count),
            "duplicate_removed": int(duplicate_removed),
        },
        "quality_checks": quality_checks,
        "quality_metrics": {
            "raw_null_rating_ratio": raw_null_rating_ratio,
            "clean_to_raw_ratio": clean_to_raw_ratio,
        },
    }
    Path("logs/netflix_performance.json").write_text(
        json.dumps(perf_report, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )

    if not quality_passed:
        raise RuntimeError(f"Netflix quality checks failed: {quality_checks}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", default="configs/pipeline.yaml")
    args = parser.parse_args()
    main(args.config)
