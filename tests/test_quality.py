import json
import pytest
from scripts.check_quality import assess, read_metrics


def test_quality_threshold_and_empty_batch():
    metrics = {"input_rows": 12, "clean_rows": 6, "rejected_rows": 6}
    assert assess(metrics, 0.5)["passed"]
    assert not assess(metrics, 0.49)["passed"]
    assert not assess(dict.fromkeys(metrics, 0), 1)["passed"]


@pytest.mark.parametrize("metrics", [
    {"input_rows": 12, "clean_rows": 6, "rejected_rows": 5},
    {"input_rows": 1, "clean_rows": True, "rejected_rows": 0},
    {"input_rows": -1, "clean_rows": 0, "rejected_rows": -1},
])
def test_invalid_counts(metrics):
    with pytest.raises(ValueError):
        assess(metrics, 0.5)


def test_metrics_snapshot(tmp_path):
    record = {"input_rows": 12, "clean_rows": 6, "rejected_rows": 6}
    (tmp_path / "part-000.json").write_text(json.dumps(record) + "\n")
    (tmp_path / "_SUCCESS").touch()
    assert read_metrics(tmp_path) == record
    (tmp_path / "part-001.json").write_text(json.dumps(record))
    with pytest.raises(ValueError, match="exactly one"):
        read_metrics(tmp_path)
