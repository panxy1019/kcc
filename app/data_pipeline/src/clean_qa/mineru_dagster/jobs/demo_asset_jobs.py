from dagster import AssetSelection, define_asset_job

from ..assets.platform_audit import daily_health_report, endpoint_snapshot
from ..assets.textbook_statistics import textbook_statistics


textbook_statistics_job = define_asset_job(
    name="textbook_statistics_job",
    selection=AssetSelection.assets(textbook_statistics),
    description=(
        "Materialize one partition of K12 textbook statistics from Stage 1 blocks."
    ),
)

platform_audit_daily_job = define_asset_job(
    name="platform_audit_daily_job",
    selection=AssetSelection.assets(endpoint_snapshot, daily_health_report),
    description=(
        "Materialize an independent HTTP endpoint snapshot and daily health report."
    ),
)


DEMO_ASSET_JOBS = [textbook_statistics_job, platform_audit_daily_job]
