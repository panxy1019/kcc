import os

from dagster import Definitions

from .assets import ALL_ASSETS
from .checks import ALL_CHECKS
from .jobs import ALL_JOBS, CPU_JOBS
from .resources import QwenKubernetesResource, RayJobResource, S3Resource
from .sensors import ALL_SENSORS, CPU_SENSORS
from clean_qa.k12_clean_qa_pipeline.dagster_defs import (
    ALL_PIPELINE_JOBS,
    CPU_PIPELINE_JOBS,
)


def definitions_for_profile(profile: str) -> Definitions:
    normalized = profile.strip().lower()
    shared = {
        "assets": ALL_ASSETS,
        "asset_checks": ALL_CHECKS,
    }
    if normalized == "cpu":
        return Definitions(
            **shared,
            jobs=[*CPU_JOBS, *CPU_PIPELINE_JOBS],
            sensors=CPU_SENSORS,
            resources={
                "s3": S3Resource(),
                "ray_jobs": RayJobResource(),
            },
        )
    if normalized == "full":
        return Definitions(
            **shared,
            jobs=[*ALL_JOBS, *ALL_PIPELINE_JOBS],
            sensors=ALL_SENSORS,
            resources={
                "s3": S3Resource(),
                "ray_jobs": RayJobResource(),
                "qwen_k8s": QwenKubernetesResource(),
            },
        )
    raise ValueError("K12_PIPELINE_PROFILE must be either 'cpu' or 'full'")


defs = definitions_for_profile(os.environ.get("K12_PIPELINE_PROFILE", "full"))
