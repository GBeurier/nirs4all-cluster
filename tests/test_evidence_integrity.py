"""Fail-closed transport/persistence regressions; no scientific SDK needed."""

import io
import types
import zipfile

import pytest
from auth_support import TestClient, create_app
from test_worker import _native_payload

from nirs4all_cluster.runners import nirs4all_run as runner
from nirs4all_cluster.schemas import NativeExperimentLaunchPayload, TaskPayload
from nirs4all_cluster.server.app import ServerConfig
from nirs4all_cluster.worker.agent import WorkerAgent


def job(payload):
    return {
        "pipeline": {"kind": "path", "path": "/p"},
        "dataset": {"kind": "shared_path", "path": "/d"},
        "nativePayload": payload,
        "outputs": {"export_best_model": False},
    }


@pytest.mark.parametrize(
    "canonical,alias",
    [
        ("fail_closed", "failClosed"),
        ("alignment_strategies", "alignmentStrategies"),
        ("published_fields", "publishedFields"),
    ],
)
def test_alias_shadow_refused_before_persistence_and_normal_leasing_works(tmp_path, canonical, alias):
    payload = _native_payload()
    handoff = payload["manifest"]["robustnessEvidencePublicationHandoff"]
    handoff[canonical] = "poison"
    with TestClient(create_app(ServerConfig(state_dir=str(tmp_path / "state")))) as client:
        response = client.post("/v1/jobs", json=job(payload))
        assert response.status_code == 422
        assert client.app.state.db.list_jobs() == []
        healthy = client.post("/v1/jobs", json=job(_native_payload()))
        assert healthy.status_code == 200
        worker = client.post("/v1/workers/register", json={"version": {"packages": {"nirs4all": "1.4.5"}}}).json()
        wid = worker["worker_id"]
        lease = client.post(f"/v1/workers/{wid}/lease")
        assert lease.status_code == 200
        task = TaskPayload.model_validate(lease.json()["task"])
        assert task.native_payload.manifest.robustness_evidence_publication_handoff.fail_closed is True
        assert client.get("/v1/jobs").status_code == 200
        assert client.post(f"/v1/workers/{wid}/heartbeat").status_code == 200


@pytest.mark.parametrize(
    "field,alias", [("legacy_config", "legacyConfig"), ("strict_campaign_specs", "strictCampaignSpecs")]
)
def test_top_level_alias_shadow_rejected(field, alias):
    with pytest.raises(ValueError, match="Ambiguous field"):
        NativeExperimentLaunchPayload.model_validate({field: {}, alias: {}})


def test_nullable_extensions_and_canonical_dump_roundtrip():
    payload = _native_payload()
    payload["extension"] = {"untouched": None}
    first = NativeExperimentLaunchPayload.model_validate(payload)
    assert NativeExperimentLaunchPayload.model_validate(first.model_dump()).model_dump() == first.model_dump()
    assert first.model_dump()["extension"] == {"untouched": None}


def test_missing_inputs_do_not_claim_global_requested_predictor_or_X():
    handoff = _native_payload()["manifest"]["robustnessEvidencePublicationHandoff"]
    trace = runner._robustness_handoff_trace(handoff)
    assert trace["status"] == "received_needs_array_publication"
    assert set(trace["missing"]) == set(handoff["publishedFields"])
    assert trace["published"] == {}
    assert trace["fail_closed"] is True


def test_evidence_workspace_uploaded_and_downloadable_after_default_cleanup(tmp_path):
    with TestClient(create_app(ServerConfig(state_dir=str(tmp_path / "server")))) as client:
        client.post("/v1/jobs", json=job(_native_payload())).raise_for_status()
        wid = client.post("/v1/workers/register", json={"version": {"packages": {"nirs4all": "1.4.5"}}}).json()[
            "worker_id"
        ]
        task = TaskPayload.model_validate(client.post(f"/v1/workers/{wid}/lease").json()["task"])
        client.post(f"/v1/tasks/{task.task_id}/start", params={"worker_id": wid}).raise_for_status()
        agent = WorkerAgent("http://unused", state_dir=tmp_path / "agent")
        agent._http.close()
        agent._http = client
        agent.worker_id = wid
        agent._attempts.add((task.task_id,task.attempt))
        workdir = tmp_path / "work"
        workspace = workdir / "workspace"
        workspace.mkdir(parents=True)
        (workspace / "arrays.parquet").write_bytes(b"retained prediction arrays")
        log = workdir / "run.log"
        log.write_text("finished")
        trace = {
            "kind": "robustness_evidence_publication_trace",
            "status": "received_needs_array_publication",
            "publication_summary": {"workspace_required": True},
        }
        execution = types.SimpleNamespace(
            result={"delivery": {"status": "not_requested"}, "extra": {"robustness_evidence_publication_trace": trace}},
            workspace_path=workspace,
            log_path=log,
        )
        assert task.outputs.keep_task_workspace is False
        agent._report_success(task, execution, None)
        artifact_id = trace["published_artifacts"]["workspace"]
        agent._cleanup(task, workdir)
        assert not workdir.exists()
        downloaded = client.get(f"/v1/artifacts/{artifact_id}")
        assert downloaded.status_code == 200
        with zipfile.ZipFile(io.BytesIO(downloaded.content)) as archive:
            assert archive.read("arrays.parquet") == b"retained prediction arrays"


def test_failed_evidence_workspace_upload_prevents_success_report(tmp_path, monkeypatch):
    task = TaskPayload(
        task_id="t",
        job_id="j",
        type="nirs4all.run",
        attempt=1,
        pipeline={"kind": "path", "path": "/p"},
        dataset={"kind": "shared_path", "path": "/d"},
        lease_expires_at=100,
        outputs={"export_best_model": False},
    )
    agent = WorkerAgent("http://unused", state_dir=tmp_path / "agent")
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    (workspace / "arrays.parquet").write_bytes(b"evidence")
    execution = types.SimpleNamespace(
        result={
            "extra": {"robustness_evidence_publication_trace": {"publication_summary": {"workspace_required": True}}}
        },
        workspace_path=workspace,
        log_path=tmp_path / "missing",
    )
    monkeypatch.setattr(agent, "_upload", lambda *a, **kw: None)
    with pytest.raises(RuntimeError, match="not delivered"):
        agent._report_success(task, execution, None)
    agent._http.close()
