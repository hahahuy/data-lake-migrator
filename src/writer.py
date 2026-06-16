import io
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

import boto3
import pyarrow as pa
from pyarrow import parquet as pq
from botocore.config import Config as BotoConfig

from src.config import TargetConfig


class Writer:
    """Parquet writer to S3-compatible storage with file sizing and manifest tracking."""

    def __init__(self, config: TargetConfig):
        self._config = config
        self._client = self._build_s3_client()
        self._ensure_bucket()

    def _build_s3_client(self):
        session = boto3.Session(
            aws_access_key_id=self._config.access_key,
            aws_secret_access_key=self._config.secret_key,
        )
        return session.client(
            "s3",
            endpoint_url=self._config.endpoint,
            region_name=self._config.region,
            config=BotoConfig(retries={"max_attempts": 3, "mode": "standard"}),
        )

    def _ensure_bucket(self):
        try:
            self._client.head_bucket(Bucket=self._config.bucket)
        except Exception:
            self._client.create_bucket(Bucket=self._config.bucket)

    def write_table(
        self, table: pa.Table, partition_path: str, file_index: int = 0
    ) -> str:
        """Write a single Arrow table as a Parquet file to S3.

        Returns the S3 object key.
        """
        if table.num_rows == 0:
            return ""

        buf = io.BytesIO()
        compression = self._config.compression or "snappy"
        pq.write_table(
            table,
            buf,
            compression=compression,
            row_group_size=65536,
            version="2.6",
        )
        buf.seek(0)

        key = f"{partition_path}/part-{file_index:05d}.{compression}.parquet"
        self._client.put_object(
            Bucket=self._config.bucket,
            Key=key,
            Body=buf.getvalue(),
        )
        return key

    def write_file_batches(
        self,
        table: pa.Table,
        partition_path: str,
        max_size_bytes: int,
    ) -> list[str]:
        """Write a table, splitting into multiple files if it exceeds max_size_bytes.
        
        Returns list of S3 object keys written.
        """
        if table.num_rows == 0:
            return []

        estimated_bytes = table.nbytes
        if estimated_bytes <= max_size_bytes:
            return [self.write_table(table, partition_path, 0)]

        # Split into row groups
        n_rows = table.num_rows
        n_splits = max(2, (estimated_bytes // max_size_bytes) + 1)
        rows_per_split = max(1, n_rows // n_splits)

        keys = []
        for i, start in enumerate(range(0, n_rows, rows_per_split)):
            end = min(start + rows_per_split, n_rows)
            sub = table.slice(start, end - start)
            key = self.write_table(sub, partition_path, i)
            if key:
                keys.append(key)

        return keys

    def write_manifest(
        self,
        table_name: str,
        partition_path: str,
        keys: list[str],
        row_count: int,
        checksum: str,
    ) -> None:
        """Append to the manifest JSON for this table."""
        manifest_key = f"_manifests/{table_name}/manifest.json"
        entry = {
            "partition_path": partition_path,
            "files": keys,
            "row_count": row_count,
            "checksum": checksum,
            "written_at": datetime.now(timezone.utc).isoformat(),
        }

        existing = []
        try:
            obj = self._client.get_object(
                Bucket=self._config.bucket, Key=manifest_key
            )
            existing = json.loads(obj["Body"].read().decode())
        except Exception:
            pass

        existing.append(entry)
        self._client.put_object(
            Bucket=self._config.bucket,
            Key=manifest_key,
            Body=json.dumps(existing, indent=2).encode(),
        )

    def list_partition_files(self, table_name: str, partition_path: str) -> list[str]:
        """List all parquet files in a partition."""
        prefix = partition_path.rstrip("/") + "/"
        keys = []
        paginator = self._client.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=self._config.bucket, Prefix=prefix):
            for obj in page.get("Contents", []):
                if obj["Key"].endswith(".parquet"):
                    keys.append(obj["Key"])
        return keys
