"""The runner reads the evidence that nirs4all 1.11 saves with a run. No SDK needed."""

import json
import sys
import types

import pytest
from test_worker import _native_payload

from nirs4all_cluster.runners import nirs4all_run as runner

NOT_REPLAYABLE = ["predictor_bundle"]
NO_INPUTS = ["row_aligned_executable_X_or_spectra", "predictor_bundle"]


class Store:
    """The reader of 1.11: there is no ``array_store``."""

    receipts = [
        {"prediction_id": "final", "missing": []},
        {"prediction_id": "fold", "missing": NOT_REPLAYABLE},
    ]

    @classmethod
    def open_readonly(cls, path):
        return cls()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        pass

    def iter_prediction_records(self, *, load_arrays):
        return iter([{"prediction_id": name, "dataset_name": "d"} for name in ("final", "fold")])

    def retained_input_evidence(self, predictions):
        if predictions != "saved with inputs":
            raise ValueError("The run has no retained inputs for this prediction")
        return self.receipts


class Result:
    best_rmse = 0.25

    def __init__(self, predictions):
        self.predictions = predictions


def _run(tmp_path, monkeypatch, run, *, handoff=True):
    names = ["nirs4all", "nirs4all.pipeline", "nirs4all.pipeline.storage", "nirs4all.pipeline.storage.workspace_store"]
    for name in names:
        monkeypatch.setitem(sys.modules, name, types.ModuleType(name))
    sys.modules["nirs4all"].run = run
    sys.modules["nirs4all"].__version__ = "1.11.0"
    sys.modules[names[-1]].WorkspaceStore = Store
    task = tmp_path / "task.json"
    task.write_text(
        json.dumps(
            {
                "pipeline": {"mode": "path", "path": "/p"},
                "dataset": {"mode": "path", "path": "/d"},
                "outputs": {"export_best_model": False},
                **({"native_payload": _native_payload()} if handoff else {}),
            }
        )
    )
    result = tmp_path / "result.json"
    arguments = {"task-file": task, "workspace": tmp_path / "w", "output-dir": tmp_path / "o", "result-file": result}
    code = runner.main([part for name, value in arguments.items() for part in (f"--{name}", str(value))])
    return code, json.loads(result.read_text())


def test_handoff_reports_the_evidence_saved_by_the_sdk(tmp_path, monkeypatch):
    code, result = _run(
        tmp_path, monkeypatch, lambda **options: Result("saved with inputs" if options.get("retain_inputs") else "bare")
    )
    trace = result["extra"]["robustness_evidence_publication_trace"]
    summary = trace["publication_summary"]
    assert code == 0
    assert (summary["status"], summary["published_prediction_count"], summary["workspace_required"]) == ("partial", 2, True)
    assert [(item["prediction_id"], item["status"], item["missing"]) for item in summary["prediction_outcomes"]] == [
        ("final", "published", []),
        ("fold", "partial", ["predictor_bundle"]),
    ]
    assert trace["missing"] == ["result_metadata.robustness_evidence.predictor_bundle"]


def test_a_dataset_that_the_sdk_cannot_keep_still_runs(tmp_path, monkeypatch):
    def run(**options):
        if options.get("retain_inputs"):
            raise ValueError("retain_inputs does not support generated, augmented or reshaped rows")
        return Result("bare")

    code, result = _run(tmp_path, monkeypatch, run)
    trace = result["extra"]["robustness_evidence_publication_trace"]
    assert code == 0
    assert trace["publication_summary"]["reason"] == "retained_inputs_unavailable"
    assert trace["published"] == {}


def test_other_errors_are_not_retried(tmp_path, monkeypatch):
    calls = []

    def run(**options):
        calls.append(options)
        raise ValueError("unknown model")

    code, result = _run(tmp_path, monkeypatch, run)
    assert code == 1
    assert len(calls) == 1
    assert "unknown model" in result["error"]


@pytest.mark.parametrize("missing,published", [(NO_INPUTS, 0), (NOT_REPLAYABLE, 1)])
def test_missing_inputs_are_named_like_before(tmp_path, monkeypatch, missing, published):
    monkeypatch.setattr(Store, "receipts", [{"prediction_id": "fold", "missing": missing}])
    _, result = _run(tmp_path, monkeypatch, lambda **options: Result("saved with inputs"))
    summary = result["extra"]["robustness_evidence_publication_trace"]["publication_summary"]
    assert summary["published_prediction_count"] == published
    assert ("X" in summary["prediction_outcomes"][0]["missing"]) is (published == 0)


def test_a_run_without_handoff_keeps_no_inputs(tmp_path, monkeypatch):
    calls = []
    _run(tmp_path, monkeypatch, lambda **options: calls.append(options) or Result("bare"), handoff=False)
    assert "retain_inputs" not in calls[0]
