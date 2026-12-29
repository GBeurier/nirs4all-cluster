"""Subprocess entrypoint: run one ``nirs4all.run()`` task and summarize it.

Invoked by the worker executor as::

    python -m nirs4all_cluster.runners.nirs4all_run \
        --task-file spec.json --workspace ws/ --output-dir out/ --result-file result.json

This is the *only* module that imports ``nirs4all``. Running it as a child
process gives crash isolation and real cancellability (the parent can terminate
it), and keeps nirs4all entirely out of the server/agent import graph.

The task spec is pre-resolved by the worker (all refs are local paths)::

    {
      "pipeline": {"mode": "path", "path": "/abs/pipeline.yaml"}
                | {"mode": "entrypoint", "entrypoint": "mod.sub:build", "sys_path": ["/abs/bundle"]},
      "dataset":  {"mode": "path", "path": "/abs/dataset_dir"}
                | {"mode": "spec", "spec": {...}},
      "params":   {"verbose": 0, "random_state": 42, "refit": true, "inner_n_jobs": 1},
      "outputs":  {"export_best_model": true, "keep_task_workspace": false},
      "rank_metric": "best_rmse"
    }
"""

from __future__ import annotations

import argparse
import hashlib
import importlib
import json
import math
import sys
import time
import traceback
from pathlib import Path
from typing import Any
from uuid import uuid4

CANONICAL_N4A_NATIVE_PROFILE = "nirs4all.n4a.container.v1"


def _sanitize(value: Any) -> Any:
    if isinstance(value, float) and not math.isfinite(value):
        return None
    return value


def _jsonable(value: Any) -> Any:
    value = _sanitize(value)
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    if isinstance(value, dict):
        return {str(k): _jsonable(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_jsonable(v) for v in value]
    return repr(value)


def _load_pipeline(spec: dict[str, Any], allow_python: bool) -> Any:
    mode = spec.get("mode")
    if mode == "path":
        return spec["path"]  # nirs4all.run accepts a YAML/JSON path string
    if mode == "entrypoint":
        if not allow_python:
            raise PermissionError("python_entrypoint pipeline requires --allow-python")
        import sys

        for p in spec.get("sys_path", []):
            if p not in sys.path:
                sys.path.insert(0, p)
        module_name, _, func_name = spec["entrypoint"].partition(":")
        module = importlib.import_module(module_name)
        builder = getattr(module, func_name or "build_pipeline")
        return builder()
    raise ValueError(f"unsupported pipeline mode: {mode!r}")


def _load_dataset(spec: dict[str, Any]) -> Any:
    mode = spec.get("mode")
    if mode == "path":
        return spec["path"]  # folder path string
    if mode == "spec":
        return spec["spec"]  # dict config for DatasetConfigs
    raise ValueError(f"unsupported dataset mode: {mode!r}")


def _summarize(result: Any, nirs4all_version: str, duration: float) -> dict[str, Any]:
    def attr(name: str) -> Any:
        try:
            return _sanitize(getattr(result, name))
        except Exception:
            return None

    best = attr("best") or {}
    raw_extra = attr("extra")
    extra = _jsonable(raw_extra) if isinstance(raw_extra, dict) else {}
    extra.update(
        {
            "best_model": best.get("model_name"),
            "task_type": best.get("task_type"),
            "metric": best.get("metric"),
        }
    )
    return {
        "status": "succeeded",
        "nirs4all_version": nirs4all_version,
        "duration_seconds": round(duration, 4),
        "metrics": {
            "best_score": attr("best_score"),
            "best_rmse": attr("best_rmse"),
            "best_r2": attr("best_r2"),
            "best_mae": _sanitize(best.get("scores", {}).get("test", {}).get("mae")),
            "best_accuracy": attr("best_accuracy"),
        },
        "counts": {"num_predictions": int(getattr(result, "num_predictions", 0) or 0)},
        "extra": extra,
    }


def _get_mapping_value(mapping: dict[str, Any], *keys: str) -> Any:
    for key in keys:
        if key in mapping:
            return mapping[key]
    return None


def _robustness_handoff_from_spec(spec: dict[str, Any]) -> dict[str, Any] | None:
    native_payload = spec.get("native_payload") or spec.get("nativePayload")
    if not isinstance(native_payload, dict):
        return None
    from nirs4all_cluster.schemas import NativeExperimentLaunchPayload

    native_payload = NativeExperimentLaunchPayload.model_validate(native_payload).model_dump()
    manifest = native_payload.get("manifest")
    if not isinstance(manifest, dict):
        return None
    handoff = _get_mapping_value(
        manifest,
        "robustnessEvidencePublicationHandoff",
        "robustness_evidence_publication_handoff",
    )
    return handoff if isinstance(handoff, dict) and handoff.get("requested", True) else None


def _robustness_handoff_trace(handoff: dict[str, Any]) -> dict[str, Any]:
    fields = _get_mapping_value(handoff, "publishedFields", "published_fields") or []
    strategies = _get_mapping_value(handoff, "alignmentStrategies", "alignment_strategies") or []
    return {
        "kind": "robustness_evidence_publication_trace",
        "publisher": "nirs4all-cluster.runner",
        "status": "received_needs_array_publication",
        "requested": handoff.get("requested", True),
        "destination": handoff.get("destination") or "result_metadata.robustness_evidence",
        "fail_closed": _get_mapping_value(handoff, "failClosed", "fail_closed") is not False,
        "alignment_strategies": strategies,
        "published_fields": fields,
        "published": {},
        "missing": fields,
        "publication_summary": {"status": "skipped", "reason": "retained_inputs_unavailable", "published_prediction_count": 0},
    }


class ModelExportError(RuntimeError):
    """Requested owner export is unsupported, incomplete or invalid; do not retry."""


def _native_archive(pipeline: str, dataset: str, params: dict[str, Any]) -> dict[str, Any]:
    from nirs4all_core import produce_n4a_native

    if params.pop("engine", None) != "native" or params.pop("native_profile", None) != CANONICAL_N4A_NATIVE_PROFILE:
        raise ModelExportError("expected engine native and the canonical .n4a profile")
    if params.pop("refit", True) is not True or params.pop("verbose", 0):
        raise ModelExportError("the canonical .n4a profile requires refit and verbose=0")
    source_id = params.pop("source_id", None)
    library = params.pop("methods_library_path", None)
    if params or not source_id or not isinstance(dataset, str) or not isinstance(pipeline, str):
        raise ModelExportError(f"expected a recipe path, IO record path and source_id; unsupported options: {sorted(params)}")
    if library is None:
        import n4m

        library = n4m.library_path()
    recipe = Path(pipeline).read_text(encoding="utf-8")
    if Path(pipeline).suffix.lower() in (".yaml", ".yml"):
        import yaml

        recipe = json.dumps(yaml.safe_load(recipe))
    identity = uuid4().hex
    return produce_n4a_native(
        record=Path(dataset).read_bytes(),
        source_id=source_id,
        recipe_json=recipe,
        methods_library_path=str(library),
        methods_library_sha256=hashlib.sha256(Path(library).read_bytes()).hexdigest(),
        run_id=f"run:cluster.{identity}",
        container_id=f"container:cluster.{identity}",
    )


def _verify_owner_model(path: Path, owner_version: str, view: dict[str, Any] | None = None) -> dict[str, Any]:
    import nirs4all

    canonical = view is not None
    if view is None:
        view = nirs4all.inspect_n4a(path)
    receipt = view["receipt"]
    if canonical:
        data = path.read_bytes()
        if hashlib.sha256(data).hexdigest() != receipt["container_sha256"] or len(data) != receipt["byte_length"]:
            raise ModelExportError("exported canonical container differs from the bytes Core sealed")
    manifest = view["manifest"]
    identities: dict[str, str] = {}
    for kind in ("model", "run", "result", "score"):
        artifacts = [a for a in manifest["artifacts"] if a.get("kind") == kind]
        if len(artifacts) != 1:
            raise ModelExportError(f"canonical container must declare exactly one {kind} artifact")
        identities[kind] = artifacts[0]["identity"]["fingerprint"]
    return {
        "status": "exported",
        "profile": manifest["schema"],
        "physical_profile": manifest["physical_profile"],
        "container_id": manifest["container_id"],
        "owner_identities": identities,
        "owner_version": owner_version,
        "sha256": receipt["container_sha256"],
        "size_bytes": receipt["byte_length"],
        "canonical_core": canonical,
    }


def main(argv: list[str] | None = None) -> int:
    raw = list(argv) if argv is not None else sys.argv[1:]
    if raw == ["--environment-version"]:
        import importlib.metadata as md
        import platform

        import nirs4all

        from ..versioning import RUNTIME_PACKAGES

        packages = {}
        for name in RUNTIME_PACKAGES:
            try:
                packages[name] = md.version(name)
            except md.PackageNotFoundError:
                pass
        packages["nirs4all"] = nirs4all.__version__
        print(
            json.dumps(
                {
                    "nirs4all": nirs4all.__version__,
                    "packages": packages,
                    "python": platform.python_version(),
                    "platform": platform.platform(),
                    "executable": sys.executable,
                }
            )
        )
        return 0
    parser = argparse.ArgumentParser(description="nirs4all-cluster task runner")
    parser.add_argument("--task-file", required=True)
    parser.add_argument("--workspace", required=True)
    parser.add_argument("--output-dir", required=True)
    parser.add_argument("--result-file", required=True)
    parser.add_argument("--allow-python", action="store_true")
    args = parser.parse_args(argv)

    result_path = Path(args.result_file)
    result_path.parent.mkdir(parents=True, exist_ok=True)
    output_dir = Path(args.output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    run_result = None
    try:
        spec = json.loads(Path(args.task_file).read_text(encoding="utf-8"))
        robustness_handoff = _robustness_handoff_from_spec(spec)
        import nirs4all  # lazy: only the runner imports nirs4all

        pipeline = _load_pipeline(spec["pipeline"], args.allow_python)
        dataset = _load_dataset(spec["dataset"])

        params = dict(spec.get("params") or {})
        canonical = "native_profile" in params
        outputs = spec.get("outputs") or {}
        if canonical and (outputs.get("keep_task_workspace") or robustness_handoff is not None):
            # The canonical Core profile writes no workspace, so the runner's default
            # isolated-task-workspace semantics cannot be honored: refuse, never drop.
            raise ModelExportError(
                "the canonical .n4a profile writes no task workspace; keep_task_workspace and robustness handoff are unsupported"
            )
        inner_n_jobs = params.pop("inner_n_jobs", 1)
        if canonical and inner_n_jobs != 1:
            # Core's single native fit has no parallelism control; an explicit request is refused
            # before any fit rather than dropped (or forwarded to a retriable SDK refusal).
            raise ModelExportError("the canonical .n4a profile does not support n_jobs or inner_n_jobs; it has no parallelism control")
        start = time.time()
        view = None
        if canonical:
            archive = _native_archive(pipeline, dataset, params)
            view = archive["view"]
            outcome = view["training"]["outcome"]
            (selection,) = outcome["execution_bundle"]["selections"].values()
            metric = selection["metric_name"]
            score = selection["selected_score"]
            summary = {
                "status": "succeeded",
                "nirs4all_version": nirs4all.__version__,
                "duration_seconds": round(time.time() - start, 4),
                "metrics": {"best_score": score, f"best_{metric}": score},
                "counts": {"num_predictions": len(outcome["outputs"])},
                "extra": {"metric": metric, "evaluation_scope": selection["evaluation_scope"]},
            }
        else:
            params.setdefault("verbose", 0)
            params.setdefault("save_charts", False)
            params.pop("n_jobs", None)
            if inner_n_jobs != 1:
                params["n_jobs"] = inner_n_jobs
            params["workspace_path"] = args.workspace
            run_result = nirs4all.run(pipeline=pipeline, dataset=dataset, **params)
            summary = _summarize(run_result, nirs4all.__version__, time.time() - start)
        summary["produced"] = {"model": None}
        if outputs.get("export_best_model", True):
            try:
                model_path = output_dir / "best_model.n4a"
                if canonical:
                    model_path.write_bytes(archive["archive_bytes"])
                else:
                    assert run_result is not None
                    run_result.export(str(model_path))
                summary["delivery"] = _verify_owner_model(model_path, nirs4all.__version__, view)
                summary["produced"]["model"] = str(model_path)
            except Exception as exc:
                raise ModelExportError(f"requested owner export failed: {type(exc).__name__}: {exc}") from exc
        else:
            summary["delivery"] = {"status": "not_requested", "canonical_core": False}
        if robustness_handoff is not None:
            summary["extra"]["robustness_evidence_publication_trace"] = _robustness_handoff_trace(robustness_handoff)

        result_path.write_text(json.dumps(summary, indent=2), encoding="utf-8")
        return 0
    except Exception as exc:
        failure = {
            "status": "failed",
            "error": f"{type(exc).__name__}: {exc}",
            "traceback": traceback.format_exc(),
            "retriable": not isinstance(exc, ModelExportError),
            "delivery": {"status": "incomplete"},
        }
        result_path.write_text(json.dumps(failure, indent=2), encoding="utf-8")
        return 1
    finally:
        if run_result is not None and hasattr(run_result, "close"):
            try:
                run_result.close()
            except Exception:
                pass


if __name__ == "__main__":
    raise SystemExit(main())
