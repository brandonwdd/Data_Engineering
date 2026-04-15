from pathlib import Path


def test_pipeline_config_exists():
    assert Path("configs/pipeline.yaml").exists()
