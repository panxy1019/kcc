from __future__ import annotations

import hashlib
import json
import uuid
from typing import Any


def json_bytes(value: Any) -> bytes:
    return json.dumps(
        value,
        ensure_ascii=False,
        indent=2,
        sort_keys=True,
    ).encode("utf-8")


def sha256_bytes(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def atomic_write_json(client, bucket: str, key: str, value: Any) -> str:
    body = json_bytes(value)
    temporary_key = f"{key}.tmp-{uuid.uuid4().hex}"
    client.put_object(
        Bucket=bucket,
        Key=temporary_key,
        Body=body,
        ContentType="application/json",
    )
    try:
        client.copy_object(
            Bucket=bucket,
            Key=key,
            CopySource={"Bucket": bucket, "Key": temporary_key},
            ContentType="application/json",
            MetadataDirective="REPLACE",
        )
    finally:
        client.delete_object(Bucket=bucket, Key=temporary_key)
    return sha256_bytes(body)
