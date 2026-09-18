#!/usr/bin/env python3
"""Offline contracts for the PR #2 K12 Dagster run-config examples.

This intentionally validates only configuration shape and data-lake boundaries.
It does not create a Dagster run, contact S3/Ray/Kubernetes, or start NPU work.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import yaml

from clean_qa.k12_clean_qa_pipeline.common.contracts import (
    normalized_object_prefix,
    prefixes_overlap,
    validated_bucket_name,
    validated_run_id,
)


PIPELINE_ROOT = Path(__file__).resolve().parents[2]
JOB_CONFIG_ROOT = PIPELINE_ROOT / "config" / "clean_qa" / "dagster_jobs"
QWEN_RUN_CONFIG_ROOT = PIPELINE_ROOT / "scripts" / "dagster_qwen_ops" / "run-configs"


def fail(path: Path, message: str) -> None:
    raise ValueError(f"{path.name}: {message}")


def load(path: Path) -> dict[str, Any]:
    document = yaml.safe_load(path.read_text())
    if not isinstance(document, dict) or not isinstance(document.get("ops"), dict):
        fail(path, "must contain an ops mapping")
    return document


def op_config(path: Path, document: dict[str, Any], op_name: str) -> dict[str, Any]:
    config = document["ops"].get(op_name, {}).get("config")
    if not isinstance(config, dict):
        fail(path, f"must contain ops.{op_name}.config")
    return config


def positive_int(path: Path, config: dict[str, Any], field: str) -> int:
    value = config.get(field)
    if not isinstance(value, int) or isinstance(value, bool) or value < 1:
        fail(path, f"{field} must be a positive integer")
    return value


def storage_contract(path: Path, config: dict[str, Any]) -> None:
    try:
        input_bucket = validated_bucket_name(config["input_bucket"], "input_bucket")
        output_bucket = validated_bucket_name(config["output_bucket"], "output_bucket")
        input_prefix = normalized_object_prefix(config["input_prefix"], "input_prefix")
        output_prefix = normalized_object_prefix(config["output_prefix"], "output_prefix")
    except (KeyError, ValueError) as error:
        fail(path, str(error))
    if prefixes_overlap(input_bucket, input_prefix, output_bucket, output_prefix):
        fail(path, "input and output prefixes must not overlap")


def validate_mineru_job(path: Path) -> None:
    config = op_config(path, load(path), "validate_run_config")
    try:
        validated_run_id(config["batch_id"])
    except (KeyError, ValueError) as error:
        fail(path, str(error))
    storage_contract(path, config)
    mode = config.get("mode")
    if mode not in {"count", "all"}:
        fail(path, "mode must be count or all")
    if mode == "count":
        positive_int(path, config, "count")
    for field in (
        "mineru_service_count",
        "inference_slots",
        "document_inflight_per_service",
        "window_prefetch",
        "download_workers",
        "upload_workers",
        "block_prepare_workers",
        "render_workers",
        "finalize_workers",
        "archive_workers",
        "multipart_chunksize_mib",
        "multipart_max_concurrency",
        "sample_size",
    ):
        positive_int(path, config, field)
    if config["mineru_service_count"] not in {1, 2}:
        fail(path, "mineru_service_count must be 1 or 2")
    if config["inference_slots"] > 8:
        fail(path, "inference_slots must not exceed 8")
    if config["document_inflight_per_service"] > 10:
        fail(path, "document_inflight_per_service must not exceed 10")
    detail_limit = config.get("document_ui_detail_limit")
    if not isinstance(detail_limit, int) or isinstance(detail_limit, bool) or not 0 <= detail_limit <= 100:
        fail(path, "document_ui_detail_limit must be an integer from 0 through 100")


def validate_registration(path: Path) -> None:
    config = op_config(path, load(path), "validate_registration_config")
    try:
        validated_run_id(config["batch_id"])
        validated_run_id(config["ray_job_id"], "ray_job_id")
    except (KeyError, ValueError) as error:
        fail(path, str(error))
    storage_contract(path, config)
    positive_int(path, config, "sample_size")


def validate_finalize(path: Path) -> None:
    config = op_config(path, load(path), "load_submission_state")
    try:
        validated_run_id(config["batch_id"])
        validated_bucket_name(config["output_bucket"], "output_bucket")
    except (KeyError, ValueError) as error:
        fail(path, str(error))


def validate_cleaning(path: Path) -> None:
    config = op_config(path, load(path), "scan_cleaning_manifest")
    try:
        validated_run_id(config["batch_id"])
        parsed_bucket = validated_bucket_name(config["parsed_bucket"], "parsed_bucket")
        output_bucket = validated_bucket_name(config["output_bucket"], "output_bucket")
        parsed_prefix = normalized_object_prefix(config["parsed_prefix"], "parsed_prefix")
        output_prefix = normalized_object_prefix(config["output_prefix"], "output_prefix")
    except (KeyError, ValueError) as error:
        fail(path, str(error))
    count = config.get("count")
    if not isinstance(count, int) or isinstance(count, bool) or count < 0:
        fail(path, "count must be a non-negative integer")
    if prefixes_overlap(parsed_bucket, parsed_prefix, output_bucket, output_prefix):
        fail(path, "parsed input and output prefixes must not overlap")


def validate_qwen_lifecycle(path: Path, op_name: str) -> None:
    config = op_config(path, load(path), op_name)
    action = config.get("action")
    if action not in {"start", "stop", "status"}:
        fail(path, "action must be start, stop, or status")
    for field in (
        "max_model_len",
        "max_num_seqs",
        "max_num_batched_tokens",
        "startup_timeout_seconds",
    ):
        if field in config:
            positive_int(path, config, field)
    utilization = config.get("gpu_memory_utilization")
    if utilization is not None and (
        not isinstance(utilization, (int, float))
        or isinstance(utilization, bool)
        or not 0 < utilization <= 1
    ):
        fail(path, "gpu_memory_utilization must be greater than 0 and at most 1")


def validate_qwen_chat(path: Path, op_name: str) -> None:
    config = op_config(path, load(path), op_name)
    for field in ("prompt", "system_prompt", "history_json"):
        if not isinstance(config.get(field), str) or not config[field].strip():
            fail(path, f"{field} must be a non-empty string")
    for field in ("max_tokens", "timeout_seconds"):
        positive_int(path, config, field)
    temperature = config.get("temperature")
    if not isinstance(temperature, (int, float)) or isinstance(temperature, bool):
        fail(path, "temperature must be numeric")
    if not 0 <= temperature <= 2:
        fail(path, "temperature must be from 0 through 2")
    if not isinstance(config.get("enable_thinking"), bool):
        fail(path, "enable_thinking must be boolean")


def main() -> None:
    mineru_files = (
        "mineru_dynamic_ui_smoke_1.yaml",
        "mineru_dynamic_ui_smoke_2.yaml",
        "mineru_smoke_10.yaml",
        "mineru_submit_all_example.yaml",
    )
    for filename in mineru_files:
        validate_mineru_job(JOB_CONFIG_ROOT / filename)
    validate_registration(JOB_CONFIG_ROOT / "register_batch_002.yaml")
    for path in sorted(JOB_CONFIG_ROOT.glob("finalize_*.yaml")):
        validate_finalize(path)
    for filename in ("cleaning_smoke_10.yaml", "cleaning_full.yaml"):
        validate_cleaning(JOB_CONFIG_ROOT / filename)
    validate_qwen_lifecycle(
        JOB_CONFIG_ROOT / "qwen_vllm_status.yaml", "configure_qwen_vllm"
    )
    validate_qwen_lifecycle(
        JOB_CONFIG_ROOT / "qwen_vllm_8npu_status.yaml", "configure_qwen_vllm_8npu"
    )
    validate_qwen_chat(JOB_CONFIG_ROOT / "qwen_chat_smoke.yaml", "submit_qwen_chat")
    validate_qwen_lifecycle(
        QWEN_RUN_CONFIG_ROOT / "lifecycle-start.yaml", "control_qwen_worker"
    )
    validate_qwen_lifecycle(
        QWEN_RUN_CONFIG_ROOT / "lifecycle-stop.yaml", "control_qwen_worker"
    )
    validate_qwen_lifecycle(
        QWEN_RUN_CONFIG_ROOT / "lifecycle-8npu-start.yaml", "control_qwen_8npu_worker"
    )
    validate_qwen_chat(QWEN_RUN_CONFIG_ROOT / "chat.yaml", "call_qwen_chat")
    print(
        "Validated PR #2 data-lake, MinerU, cleaning, finalize, registration, Qwen lifecycle, and chat profiles"
    )


if __name__ == "__main__":
    main()
