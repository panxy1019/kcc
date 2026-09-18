from __future__ import annotations

import re
from typing import Any

from .hashing import canonical_sha256


_BUCKET_NAME = re.compile(r"^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$")
_RUN_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")


def validated_bucket_name(value: str, field: str) -> str:
    """Return a valid S3/MinIO bucket name without accepting object paths."""
    if not isinstance(value, str) or not _BUCKET_NAME.fullmatch(value):
        raise ValueError(f"{field} must be a valid bucket name")
    return value


def normalized_object_prefix(value: str, field: str) -> str:
    """Normalize a non-root object prefix and reject traversal-like segments."""
    if not isinstance(value, str):
        raise ValueError(f"{field} must be a non-empty object prefix")
    prefix = value.strip("/")
    if not prefix:
        raise ValueError(f"{field} must be a non-empty object prefix")
    if any(part in {"", ".", ".."} for part in prefix.split("/")):
        raise ValueError(f"{field} must not contain empty or traversal path segments")
    if any(ord(character) < 32 for character in prefix):
        raise ValueError(f"{field} must not contain control characters")
    return prefix


def validated_run_id(value: str, field: str = "batch_id") -> str:
    """Validate IDs used in control-object paths and Dagster/Ray metadata."""
    if not isinstance(value, str) or not _RUN_ID.fullmatch(value):
        raise ValueError(
            f"{field} must contain 1-128 letters, digits, dot, underscore, or dash"
        )
    return value


def prefixes_overlap(
    left_bucket: str,
    left_prefix: str,
    right_bucket: str,
    right_prefix: str,
) -> bool:
    if left_bucket != right_bucket:
        return False
    left = left_prefix.strip("/")
    right = right_prefix.strip("/")
    return left == right or left.startswith(right + "/") or right.startswith(left + "/")


def resume_contract_matches(marker: dict[str, Any], contract: dict[str, Any]) -> bool:
    return marker.get("input_contract_sha256") == canonical_sha256(contract)
