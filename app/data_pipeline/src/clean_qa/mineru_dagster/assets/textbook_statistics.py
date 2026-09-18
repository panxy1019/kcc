import json
from collections import Counter
from datetime import datetime, timezone

from dagster import (
    AssetExecutionContext,
    AssetKey,
    Field,
    MaterializeResult,
    MetadataValue,
    asset,
)

from ..partitions import batch_partitions
from .demo_io import atomic_write_json, sha256_bytes


TEXTBOOK_STATISTICS_KEY = AssetKey(["k12", "textbook_statistics"])
TEXTBOOK_STATISTICS_CONTROL_PREFIX = (
    "stage1/platform-smoke/asset-demos/_control/textbook-statistics"
)


@asset(
    key=TEXTBOOK_STATISTICS_KEY,
    deps=[AssetKey("cleaned_documents")],
    partitions_def=batch_partitions,
    group_name="k12_analytics_demo",
    kinds={"s3", "python", "analytics"},
    description=(
        "Demo Stage 1 consumer that summarizes blocks and exercises from "
        "cleaned_documents without changing the production pipeline."
    ),
    required_resource_keys={"s3"},
    config_schema={
        "input_bucket": Field(str, default_value="k12-cleaned-corpus"),
        "input_prefix": Field(
            str,
            default_value=(
                "stage1/platform-smoke/cpu-reusable-run-20260914T071348Z"
            ),
        ),
        "output_bucket": Field(str, default_value="k12-cleaned-corpus"),
        "output_prefix": Field(
            str,
            default_value=(
                "stage1/platform-smoke/asset-demos/textbook-statistics-v1"
            ),
        ),
        "max_documents": Field(int, default_value=10),
    },
)
def textbook_statistics(
    context: AssetExecutionContext,
) -> MaterializeResult:
    config = context.op_config
    if config["max_documents"] < 0:
        raise ValueError("max_documents must be zero or positive")
    source_prefix = config["input_prefix"].rstrip("/")
    output_prefix = config["output_prefix"].rstrip("/")
    if (
        config["input_bucket"] == config["output_bucket"]
        and output_prefix.startswith(source_prefix + "/")
    ):
        raise ValueError("output_prefix must not be inside input_prefix")

    s3 = context.resources.s3
    client = s3.client()
    source_summary = s3.read_json(
        config["input_bucket"],
        f"{source_prefix}/_SUMMARY.json",
    )
    if source_summary.get("status") != "success":
        raise RuntimeError(f"Stage 1 source is not successful: {source_summary}")

    objects = list(s3.list_prefix(config["input_bucket"], source_prefix + "/"))
    object_keys = {row["Key"] for row in objects}
    block_keys = sorted(key for key in object_keys if key.endswith("/blocks.jsonl"))
    if config["max_documents"]:
        block_keys = block_keys[: config["max_documents"]]
    if not block_keys:
        raise RuntimeError("No blocks.jsonl objects found in the configured input")

    block_types: Counter[str] = Counter()
    documents: list[dict] = []
    total_blocks = 0
    total_exercises = 0
    source_hashes: dict[str, str] = {}

    for block_key in block_keys:
        document_id = block_key.removeprefix(source_prefix + "/").split("/", 1)[0]
        success_key = f"{source_prefix}/{document_id}/_SUCCESS.json"
        if success_key not in object_keys:
            raise RuntimeError(f"Missing Stage 1 success marker: {success_key}")
        block_body = client.get_object(
            Bucket=config["input_bucket"],
            Key=block_key,
        )["Body"].read()
        rows = [
            json.loads(line)
            for line in block_body.decode("utf-8").splitlines()
            if line.strip()
        ]
        exercise_count = sum(row.get("block_type") == "exercise" for row in rows)
        block_types.update(str(row.get("block_type") or "unknown") for row in rows)
        total_blocks += len(rows)
        total_exercises += exercise_count
        source_hashes[document_id] = sha256_bytes(block_body)
        documents.append(
            {
                "document_id": document_id,
                "block_count": len(rows),
                "exercise_count": exercise_count,
                "blocks_sha256": source_hashes[document_id],
            }
        )

    batch_id = context.partition_key
    target_prefix = f"{output_prefix}/{batch_id}"
    report_key = f"{target_prefix}/summary.json"
    report = {
        "asset_key": TEXTBOOK_STATISTICS_KEY.to_user_string(),
        "partition_key": batch_id,
        "status": "success",
        "created_at": datetime.now(timezone.utc).isoformat(),
        "source_bucket": config["input_bucket"],
        "source_prefix": source_prefix,
        "document_count": len(documents),
        "total_blocks": total_blocks,
        "total_exercises": total_exercises,
        "block_types": dict(sorted(block_types.items())),
        "documents": documents,
    }
    report_sha256 = atomic_write_json(
        client,
        config["output_bucket"],
        report_key,
        report,
    )
    success_key = f"{target_prefix}/_SUCCESS.json"
    success_marker = {
        "asset_key": TEXTBOOK_STATISTICS_KEY.to_user_string(),
        "partition_key": batch_id,
        "status": "success",
        "report_key": report_key,
        "report_sha256": report_sha256,
        "completed_at": datetime.now(timezone.utc).isoformat(),
    }
    atomic_write_json(client, config["output_bucket"], success_key, success_marker)
    atomic_write_json(
        client,
        config["output_bucket"],
        f"{TEXTBOOK_STATISTICS_CONTROL_PREFIX}/{batch_id}.json",
        {
            **success_marker,
            "bucket": config["output_bucket"],
            "success_key": success_key,
        },
    )

    return MaterializeResult(
        metadata={
            "partition_key": batch_id,
            "source": MetadataValue.path(
                f"s3://{config['input_bucket']}/{source_prefix}"
            ),
            "output": MetadataValue.path(
                f"s3://{config['output_bucket']}/{target_prefix}"
            ),
            "document_count": len(documents),
            "total_blocks": total_blocks,
            "total_exercises": total_exercises,
            "block_type_counts": MetadataValue.json(dict(sorted(block_types.items()))),
        }
    )
