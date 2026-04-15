from pathlib import Path

import pandas as pd
import yaml


def test_real_data_quality_regression_thresholds() -> None:
    config_path = Path("configs/pipeline.yaml")
    ratings_path = Path("data/raw/Netflix_Dataset_Rating.csv")
    assert config_path.exists()
    assert ratings_path.exists()

    cfg = yaml.safe_load(config_path.read_text(encoding="utf-8"))
    quality = cfg["quality"]

    # Use a bounded sample to keep CI and local runs stable.
    sample = pd.read_csv(ratings_path, nrows=200_000)
    assert len(sample) > 0

    raw_null_ratio = float(sample["Rating"].isna().mean())
    clean = (
        sample.dropna(subset=["User_ID", "Movie_ID", "Rating"])
        .loc[(sample["Rating"] >= quality["rating_min"]) & (sample["Rating"] <= quality["rating_max"])]
        .drop_duplicates(subset=["User_ID", "Movie_ID", "Rating"])
    )
    clean_to_raw_ratio = float(len(clean) / len(sample))
    invalid_after_clean = int(((clean["Rating"] < quality["rating_min"]) | (clean["Rating"] > quality["rating_max"])).sum())

    assert raw_null_ratio <= quality["max_null_rating_ratio"]
    assert clean_to_raw_ratio >= quality["min_clean_to_raw_ratio"]
    assert invalid_after_clean == 0
