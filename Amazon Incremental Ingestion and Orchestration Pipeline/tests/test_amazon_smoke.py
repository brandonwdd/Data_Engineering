from pathlib import Path


def test_config_exists():
    assert Path("configs/pipeline.yaml").exists()
