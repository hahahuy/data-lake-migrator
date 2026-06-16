import json
import hashlib
from datetime import datetime, timezone
from pathlib import Path
from typing import AsyncIterator

import duckdb
import pyarrow as pa

from src.extractors.base import Extractor


class Verifier:
    """Row-level consistency checker between source and data lake."""

    def __init__(self, verification_dir: str = "_verification"):
        self._dir = verification_dir

    def compute_lake_checksums(
        self, file_paths: list[str], cursor_column: str
    ) -> list[dict]:
        """Compute id + md5 checksum for each row in lake parquet files.

        Uses DuckDB for efficient columnar processing.
        """
        if not file_paths:
            return []

        files_str = ", ".join(f"'{p}'" for p in file_paths)
        con = duckdb.connect()
        result = con.execute(
            f"""
            SELECT {cursor_column},
                   md5(CAST(row_to_json(t) AS TEXT)) AS cksum
            FROM read_parquet([{files_str}]) t
            ORDER BY {cursor_column}
            """
        ).fetchall()

        return [
            {"cursor": str(r[0]), "checksum": r[1]}
            for r in result
        ]

    async def compute_source_checksums(
        self,
        extractor: Extractor,
        table: str,
        cursor_column: str,
        partition_where: str = "",
        watermark: str | None = None,
    ) -> list[dict]:
        """Compute checksums from source for a given partition."""
        checksums: list[dict] = []

        # Use a batch approach via extractor
        async for batch in extractor.extract_batches(
            table=table,
            cursor_column=cursor_column,
            batch_size=5000,
            watermark=watermark,
        ):
            if batch.num_rows == 0:
                continue
            # Compute md5 per row
            for i in range(batch.num_rows):
                row_dict = {col: batch.column(col)[i].as_py() for col in batch.schema.names}
                cksum = hashlib.md5(
                    json.dumps(row_dict, sort_keys=True, default=str).encode()
                ).hexdigest()
                cursor_val = batch.column(cursor_column)[i].as_py()
                checksums.append({"cursor": str(cursor_val), "checksum": cksum})

        return checksums

    def diff_checksums(
        self,
        source: list[dict],
        lake: list[dict],
    ) -> dict:
        """Compare source and lake checksums, return diff report."""
        source_map = {r["cursor"]: r["checksum"] for r in source}
        lake_map = {r["cursor"]: r["checksum"] for r in lake}

        source_keys = set(source_map.keys())
        lake_keys = set(lake_map.keys())

        missing_rows = sorted(source_keys - lake_keys)
        extra_rows = sorted(lake_keys - source_keys)
        common_keys = source_keys & lake_keys
        corrupted_rows = [
            k for k in common_keys if source_map[k] != lake_map[k]
        ]

        return {
            "source_count": len(source),
            "lake_count": len(lake),
            "matched_rows": len(common_keys) - len(corrupted_rows),
            "missing_rows": missing_rows[:100],  # cap at 100 to keep reports readable
            "extra_rows": extra_rows[:100],
            "corrupted_rows": corrupted_rows[:100],
            "checksum_ok": len(missing_rows) == 0
                          and len(extra_rows) == 0
                          and len(corrupted_rows) == 0,
            "verification_time": datetime.now(timezone.utc).isoformat(),
        }

    def write_report(
        self, table_name: str, report: dict
    ) -> str:
        """Write verification report to a JSON file."""
        path = Path(f"{self._dir}/{table_name}")
        path.mkdir(parents=True, exist_ok=True)
        timestamp = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        report_path = path / f"run-{timestamp}.json"
        report_path.write_text(json.dumps(report, indent=2))
        return str(report_path)
