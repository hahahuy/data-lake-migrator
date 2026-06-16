import json
from pathlib import Path
from typing import Optional

import boto3


class ManifestManager:
    """Read/write manifest files from S3 to track migration state."""

    def __init__(self, s3_client, bucket: str):
        self._client = s3_client
        self._bucket = bucket

    def get_latest_schema(self, table_name: str) -> Optional[list[dict]]:
        """Read the most recent schema event for a table."""
        try:
            prefix = f"_schema_events/{table_name}/"
            paginator = self._client.get_paginator("list_objects_v2")
            events = []
            for page in paginator.paginate(Bucket=self._bucket, Prefix=prefix):
                for obj in page.get("Contents", []):
                    events.append(obj["Key"])
            if not events:
                return None
            events.sort()
            latest = self._client.get_object(Bucket=self._bucket, Key=events[-1])
            return json.loads(latest["Body"].read().decode())
        except Exception:
            return None

    def get_table_manifest(self, table_name: str) -> list[dict]:
        """Read the full manifest for a table."""
        try:
            key = f"_manifests/{table_name}/manifest.json"
            obj = self._client.get_object(Bucket=self._bucket, Key=key)
            return json.loads(obj["Body"].read().decode())
        except Exception:
            return []
