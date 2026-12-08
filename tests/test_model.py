from pathlib import Path

from ml.train import train


def test_prediction_beats_last_value_baseline(tmp_path: Path):
    metrics = train(days=4, seed=7, output=tmp_path, n_estimators=80)
    prediction = metrics["prediction"]
    assert prediction["beats_baseline"] is True
    assert prediction["mae"] < prediction["baseline_mae"]
    assert prediction["rmse"] < prediction["baseline_rmse"]
    anomaly = metrics["anomaly"]
    assert anomaly["f1"] >= 0.6
    assert (tmp_path / "congestion.json").exists()
