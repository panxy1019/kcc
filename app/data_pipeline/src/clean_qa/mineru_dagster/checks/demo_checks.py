from __future__ import annotations

from dagster import AssetCheckResult, asset_check

from ..assets.platform_audit import (
    PLATFORM_AUDIT_CONTROL_PREFIX,
    PLATFORM_AUDIT_REPORT_KEY,
    platform_audit_partitions,
)
from ..assets.textbook_statistics import (
    TEXTBOOK_STATISTICS_CONTROL_PREFIX,
    TEXTBOOK_STATISTICS_KEY,
)
from ..partitions import batch_partitions


@asset_check(
    asset=TEXTBOOK_STATISTICS_KEY,
    name="statistics_report_published",
    partitions_def=batch_partitions,
    required_resource_keys={"s3"},
)
def statistics_report_published(context) -> AssetCheckResult:
    key = f"{TEXTBOOK_STATISTICS_CONTROL_PREFIX}/{context.partition_key}.json"
    try:
        registration = context.resources.s3.read_json("k12-cleaned-corpus", key)
        client = context.resources.s3.client()
        client.head_object(
            Bucket=registration["bucket"],
            Key=registration["report_key"],
        )
        client.head_object(
            Bucket=registration["bucket"],
            Key=registration["success_key"],
        )
        passed = registration.get("status") == "success"
        metadata = {
            "partition_key": context.partition_key,
            "report_key": registration["report_key"],
            "success_key": registration["success_key"],
        }
    except Exception as exc:
        passed = False
        metadata = {
            "partition_key": context.partition_key,
            "error": repr(exc),
        }
    return AssetCheckResult(passed=passed, metadata=metadata)


@asset_check(
    asset=PLATFORM_AUDIT_REPORT_KEY,
    name="endpoint_report_complete",
    partitions_def=platform_audit_partitions,
    required_resource_keys={"s3"},
)
def endpoint_report_complete(context) -> AssetCheckResult:
    key = f"{PLATFORM_AUDIT_CONTROL_PREFIX}/{context.partition_key}.json"
    try:
        registration = context.resources.s3.read_json("k12-cleaned-corpus", key)
        client = context.resources.s3.client()
        client.head_object(
            Bucket=registration["bucket"],
            Key=registration["report_key"],
        )
        client.head_object(
            Bucket=registration["bucket"],
            Key=registration["success_key"],
        )
        passed = (
            registration.get("status") == "healthy"
            and int(registration.get("endpoint_count", 0)) > 0
        )
        metadata = {
            "partition_key": context.partition_key,
            "status": registration.get("status"),
            "endpoint_count": int(registration.get("endpoint_count", 0)),
            "report_key": registration["report_key"],
        }
    except Exception as exc:
        passed = False
        metadata = {
            "partition_key": context.partition_key,
            "error": repr(exc),
        }
    return AssetCheckResult(passed=passed, metadata=metadata)


DEMO_CHECKS = [statistics_report_published, endpoint_report_complete]
