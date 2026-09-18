import os
import time
from datetime import datetime, timezone

import requests
from dagster import (
    AssetExecutionContext,
    AssetIn,
    AssetKey,
    DailyPartitionsDefinition,
    Field,
    MaterializeResult,
    MetadataValue,
    Output,
    asset,
)

from .demo_io import atomic_write_json


PLATFORM_AUDIT_SNAPSHOT_KEY = AssetKey(["platform_audit", "endpoint_snapshot"])
PLATFORM_AUDIT_REPORT_KEY = AssetKey(["platform_audit", "daily_health_report"])
PLATFORM_AUDIT_CONTROL_PREFIX = (
    "stage1/platform-smoke/asset-demos/_control/platform-audit"
)
platform_audit_partitions = DailyPartitionsDefinition(
    start_date="2026-01-01",
    end_offset=1,
)


def default_audit_endpoints() -> list[str]:
    endpoints = ["http://127.0.0.1:3000/server_info"]
    ray_dashboard = os.environ.get("RAY_DASHBOARD_ADDRESS", "").rstrip("/")
    if ray_dashboard:
        endpoints.append(f"{ray_dashboard}/api/version")
    return endpoints


@asset(
    key=PLATFORM_AUDIT_SNAPSHOT_KEY,
    partitions_def=platform_audit_partitions,
    group_name="platform_audit_demo",
    kinds={"http", "monitoring", "s3"},
    description=(
        "Independent demo asset that captures HTTP endpoint health without depending "
        "on any K12 data asset."
    ),
    required_resource_keys={"s3"},
    config_schema={
        "endpoints": Field([str], default_value=default_audit_endpoints()),
        "timeout_seconds": Field(float, default_value=5.0),
        "output_bucket": Field(str, default_value="k12-cleaned-corpus"),
        "output_prefix": Field(
            str,
            default_value="stage1/platform-smoke/asset-demos/platform-audit-v1",
        ),
    },
)
def endpoint_snapshot(
    context: AssetExecutionContext,
):
    config = context.op_config
    if config["timeout_seconds"] <= 0:
        raise ValueError("timeout_seconds must be positive")
    if not config["endpoints"]:
        raise ValueError("at least one endpoint is required")

    rows = []
    for endpoint in config["endpoints"]:
        started = time.perf_counter()
        try:
            response = requests.get(endpoint, timeout=config["timeout_seconds"])
            status_code = response.status_code
            healthy = 200 <= status_code < 300
            error = None
        except requests.RequestException as exc:
            status_code = None
            healthy = False
            error = repr(exc)
        rows.append(
            {
                "endpoint": endpoint,
                "healthy": healthy,
                "status_code": status_code,
                "latency_ms": round((time.perf_counter() - started) * 1000, 3),
                "error": error,
                "observed_at": datetime.now(timezone.utc).isoformat(),
            }
        )

    batch_date = context.partition_key
    output_prefix = config["output_prefix"].rstrip("/")
    snapshot_key = f"{output_prefix}/{batch_date}/snapshot.json"
    atomic_write_json(
        context.resources.s3.client(),
        config["output_bucket"],
        snapshot_key,
        {
            "asset_key": PLATFORM_AUDIT_SNAPSHOT_KEY.to_user_string(),
            "partition_key": batch_date,
            "results": rows,
        },
    )
    yield Output(
        rows,
        metadata={
            "partition_key": batch_date,
            "endpoint_count": len(rows),
            "healthy_count": sum(row["healthy"] for row in rows),
            "snapshot": MetadataValue.path(
                f"s3://{config['output_bucket']}/{snapshot_key}"
            ),
            "endpoint_results": MetadataValue.json(rows),
        },
    )


@asset(
    key=PLATFORM_AUDIT_REPORT_KEY,
    ins={"snapshot": AssetIn(key=PLATFORM_AUDIT_SNAPSHOT_KEY)},
    partitions_def=platform_audit_partitions,
    group_name="platform_audit_demo",
    kinds={"json", "monitoring", "s3"},
    description="Daily report derived from the independent endpoint snapshot asset.",
    required_resource_keys={"s3"},
    config_schema={
        "output_bucket": Field(str, default_value="k12-cleaned-corpus"),
        "output_prefix": Field(
            str,
            default_value="stage1/platform-smoke/asset-demos/platform-audit-v1",
        ),
        "fail_on_unhealthy": Field(bool, default_value=True),
    },
)
def daily_health_report(
    context: AssetExecutionContext,
    snapshot: list[dict],
) -> MaterializeResult:
    config = context.op_config
    unhealthy = [row for row in snapshot if not row["healthy"]]
    batch_date = context.partition_key
    output_prefix = config["output_prefix"].rstrip("/")
    target_prefix = f"{output_prefix}/{batch_date}"
    report_key = f"{target_prefix}/report.json"
    report = {
        "asset_key": PLATFORM_AUDIT_REPORT_KEY.to_user_string(),
        "partition_key": batch_date,
        "status": "healthy" if not unhealthy else "degraded",
        "created_at": datetime.now(timezone.utc).isoformat(),
        "endpoint_count": len(snapshot),
        "healthy_count": len(snapshot) - len(unhealthy),
        "unhealthy_count": len(unhealthy),
        "results": snapshot,
    }
    client = context.resources.s3.client()
    report_sha256 = atomic_write_json(
        client,
        config["output_bucket"],
        report_key,
        report,
    )
    if unhealthy and config["fail_on_unhealthy"]:
        raise RuntimeError(f"Unhealthy endpoints: {[row['endpoint'] for row in unhealthy]}")

    success_key = f"{target_prefix}/_SUCCESS.json"
    success_marker = {
        "asset_key": PLATFORM_AUDIT_REPORT_KEY.to_user_string(),
        "partition_key": batch_date,
        "status": report["status"],
        "report_key": report_key,
        "report_sha256": report_sha256,
        "completed_at": datetime.now(timezone.utc).isoformat(),
    }
    atomic_write_json(client, config["output_bucket"], success_key, success_marker)
    atomic_write_json(
        client,
        config["output_bucket"],
        f"{PLATFORM_AUDIT_CONTROL_PREFIX}/{batch_date}.json",
        {
            **success_marker,
            "bucket": config["output_bucket"],
            "success_key": success_key,
            "endpoint_count": len(snapshot),
        },
    )

    return MaterializeResult(
        metadata={
            "partition_key": batch_date,
            "status": report["status"],
            "endpoint_count": len(snapshot),
            "healthy_count": len(snapshot) - len(unhealthy),
            "unhealthy_count": len(unhealthy),
            "output": MetadataValue.path(
                f"s3://{config['output_bucket']}/{target_prefix}"
            ),
            "endpoint_results": MetadataValue.json(snapshot),
        }
    )
