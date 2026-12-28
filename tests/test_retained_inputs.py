"""A handoff cannot make the runner promise inputs the SDK does not save."""

import json
import sys
import types

from test_worker import _native_payload

from nirs4all_cluster.runners import nirs4all_run as runner


def _run(tmp_path, monkeypatch, run, *, handoff=True):
    monkeypatch.setitem(sys.modules, "nirs4all", types.SimpleNamespace(run=run, __version__="1.11.0"))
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


def test_handoff_reports_missing_inputs(tmp_path, monkeypatch):
    code, result = _run(tmp_path, monkeypatch, lambda **options: types.SimpleNamespace(best={}))
    trace = result["extra"]["robustness_evidence_publication_trace"]
    assert code == 0
    assert trace["publication_summary"]["reason"] == "retained_inputs_unavailable"
    assert trace["published"] == {}
    assert trace["missing"] == trace["published_fields"]


def test_other_errors_are_not_retried(tmp_path, monkeypatch):
    calls = []

    def run(**options):
        calls.append(options)
        raise ValueError("unknown model")

    code, result = _run(tmp_path, monkeypatch, run)
    assert code == 1
    assert len(calls) == 1
    assert "unknown model" in result["error"]


def test_a_run_without_handoff_keeps_no_inputs(tmp_path, monkeypatch):
    calls = []
    _run(tmp_path, monkeypatch, lambda **options: calls.append(options) or types.SimpleNamespace(best={}), handoff=False)
    assert "retain_inputs" not in calls[0]
