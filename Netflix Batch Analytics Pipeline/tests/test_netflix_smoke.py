from pathlib import Path
import yaml


def test_config_exists():
    assert Path("configs/pipeline.yaml").exists()


def test_quality_thresholds_exist():
    cfg = yaml.safe_load(Path("configs/pipeline.yaml").read_text(encoding="utf-8"))
    assert "quality" in cfg
    assert "max_null_rating_ratio" in cfg["quality"]
    assert "min_clean_to_raw_ratio" in cfg["quality"]
