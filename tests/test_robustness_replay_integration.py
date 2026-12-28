"""Worker export and replay with unavailable robustness inputs."""

import json

import pytest

nirs4all = pytest.importorskip("nirs4all")
np = pytest.importorskip("numpy")

from nirs4all_cluster.runners import nirs4all_run as runner  # noqa: E402


def _run_with_handoff(tmp_path):
    dataset = tmp_path / "dataset"
    dataset.mkdir()
    rng = np.random.default_rng(42)
    X = rng.normal(size=(48, 12))
    y = X[:, 0] * 2 + X[:, 3] - X[:, 7]
    for partition, selected in [("cal", slice(0, 36)), ("val", slice(36, 48))]:
        np.savetxt(
            dataset / f"X{partition}.csv",
            X[selected],
            delimiter=";",
            header=";".join(str(1100 + 5 * i) for i in range(12)),
            comments="",
        )
        np.savetxt(dataset / f"Y{partition}.csv", y[selected], delimiter=";", header="target", comments="")
    pipeline = tmp_path / "pipeline.yaml"
    pipeline.write_text(
        "pipeline:\n  - class: sklearn.model_selection.KFold\n    params:\n"
        "      n_splits: 3\n      shuffle: true\n      random_state: 42\n"
        "  - class: sklearn.preprocessing.StandardScaler\n"
        "  - class: sklearn.cross_decomposition.PLSRegression\n    params:\n      n_components: 3\n"
    )
    task = tmp_path / "task.json"
    task.write_text(
        json.dumps(
            {
                "pipeline": {"mode": "path", "path": str(pipeline)},
                "dataset": {"mode": "path", "path": str(dataset)},
                "params": {"random_state": 42, "refit": True},
                "outputs": {"export_best_model": True, "keep_task_workspace": False},
                "native_payload": {
                    "manifest": {
                        "robustnessEvidencePublicationHandoff": {
                            "kind": "robustness_evidence_publication_handoff",
                            "requested": True,
                            "destination": "result_metadata.robustness_evidence",
                            "failClosed": True,
                            "publishedFields": [
                                "prediction_arrays.X",
                                "result_metadata.robustness_evidence.X",
                                "result_metadata.robustness_evidence.predictor_bundle",
                            ],
                            "alignmentStrategies": ["sample_indices"],
                        }
                    }
                },
            }
        )
    )
    workspace = tmp_path / "workspace"
    result_file = tmp_path / "result.json"
    assert (
        runner.main(
            [
                "--task-file",
                str(task),
                "--workspace",
                str(workspace),
                "--output-dir",
                str(tmp_path / "outputs"),
                "--result-file",
                str(result_file),
            ]
        )
        == 0
    )
    return workspace, json.loads(result_file.read_text()), X, y


def test_handoff_reports_missing_inputs_and_export_replays(tmp_path):
    from sklearn.cross_decomposition import PLSRegression
    from sklearn.pipeline import make_pipeline
    from sklearn.preprocessing import StandardScaler

    workspace, result, X, y = _run_with_handoff(tmp_path)
    trace = result["extra"]["robustness_evidence_publication_trace"]
    assert trace["missing"] == trace["published_fields"]
    assert not trace["published"]
    with nirs4all.open_workspace(workspace) as saved:
        assert len(saved.find_runs()) == 1
    expected = make_pipeline(StandardScaler(), PLSRegression(n_components=3)).fit(X[:36], y[:36]).predict(X[36:])
    predicted = nirs4all.predict(result["produced"]["model"], X[36:])
    np.testing.assert_allclose(predicted.y_pred.ravel(), expected.ravel(), atol=1e-10)
    assert result["metrics"]["best_mae"] == pytest.approx(np.abs(expected.ravel() - y[36:]).mean())
