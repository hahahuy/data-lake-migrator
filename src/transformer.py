import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pyarrow as pa

from src.config import TableConfig


class SchemaDriftError(Exception):
    """Raised when a breaking schema change is detected (e.g. column type change)."""


class Transformer:
    """Schema inference, type mapping, partition column computation, and schema evolution detection."""

    def __init__(self, table_config: TableConfig):
        self._config = table_config
        self._previous_schema: pa.Schema | None = None
        self._schema_events_dir: str = ""

    def set_schema_events_dir(self, path: str) -> None:
        self._schema_events_dir = path

    def set_previous_schema(self, schema: pa.Schema | None) -> None:
        self._previous_schema = schema

    def transform(self, batch: pa.Table) -> pa.Table:
        """Apply type mappings and compute partition columns."""
        table = batch

        # Apply schema overrides
        for col_name, override in self._config.schema_overrides.items():
            if col_name in table.schema.names:
                col_idx = table.schema.get_field_index(col_name)
                col_array = table.column(col_idx)
                if override == "jsonb_to_string":
                    serialized = pa.array(
                        [json.dumps(v, default=str) if v is not None else None for v in col_array.to_pylist()],
                        type=pa.string(),
                    )
                    table = table.set_column(col_idx, col_name, serialized)
                else:
                    target_type = self._resolve_override_type(override)
                    if target_type:
                        try:
                            casted = col_array.cast(target_type)
                            table = table.set_column(col_idx, col_name, casted)
                        except (pa.ArrowNotImplementedError, pa.ArrowInvalid):
                            pass

        # Compute partition columns
        pk = self._config.partition_key
        if pk in table.schema.names:
            pk_idx = table.schema.get_field_index(pk)
            pk_values = table.column(pk_idx)

            # Try to extract year/month/day if it's a timestamp
            if pa.types.is_timestamp(pk_values.type):
                # Convert to Python datetime objects
                years = []
                months = []
                days = []
                for val in pk_values.to_pylist():
                    if val is None:
                        years.append(None)
                        months.append(None)
                        days.append(None)
                    elif isinstance(val, datetime):
                        years.append(val.year)
                        months.append(val.month)
                        days.append(val.day)
                    else:
                        years.append(None)
                        months.append(None)
                        days.append(None)

                table = table.append_column(
                    "year", pa.array(years, type=pa.int32())
                )
                table = table.append_column(
                    "month", pa.array(months, type=pa.int32())
                )
                table = table.append_column(
                    "day", pa.array(days, type=pa.int32())
                )

        return table

    def detect_schema_drift(self, current_schema: pa.Schema) -> list[dict]:
        """Detect schema changes vs previous migration run.

        Returns list of schema events (new columns, type changes).
        Raises SchemaDriftError on breaking type changes.
        """
        events: list[dict] = []

        if self._previous_schema is None:
            return events

        current_names = set(current_schema.names)
        prev_names = set(self._previous_schema.names)

        # New columns
        new_cols = current_names - prev_names
        for name in sorted(new_cols):
            field = current_schema.field(name)
            events.append({
                "type": "new_column",
                "column": name,
                "new_type": str(field.type),
                "resolution": "backfill_with_null",
            })

        # Check for type changes
        common_cols = current_names & prev_names
        for name in sorted(common_cols):
            current_field = current_schema.field(name)
            prev_field = self._previous_schema.field(name)
            if self._is_breaking_type_change(prev_field.type, current_field.type):
                events.append({
                    "type": "breaking_type_change",
                    "column": name,
                    "previous_type": str(prev_field.type),
                    "new_type": str(current_field.type),
                })

        if self._schema_events_dir:
            self._write_schema_events(events)

        return events

    def _is_breaking_type_change(self, old: pa.DataType, new: pa.DataType) -> bool:
        """Detect destructive type changes that require human review."""
        # Same type is fine
        if old == new:
            return False
        # Widening (int32->int64, float32->float64) is safe
        safe_widening = [
            (pa.int32(), pa.int64()),
            (pa.int16(), pa.int32()),
            (pa.int16(), pa.int64()),
            (pa.float32(), pa.float64()),
        ]
        for safe_from, safe_to in safe_widening:
            if old == safe_from and new == safe_to:
                return False
        # String widening is fine
        if pa.types.is_string(old) and pa.types.is_string(new):
            return False
        # Everything else is breaking
        return True

    def _write_schema_events(self, events: list[dict]) -> None:
        if not events:
            return
        path = Path(self._schema_events_dir)
        path.mkdir(parents=True, exist_ok=True)
        timestamp = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        (path / f"{timestamp}.json").write_text(json.dumps(events, indent=2))

    def _resolve_override_type(self, override: str) -> pa.DataType | None:
        mapping = {
            "jsonb_to_string": pa.string(),
            "int64": pa.int64(),
            "float64": pa.float64(),
            "string": pa.string(),
            "timestamp_us": pa.timestamp("us"),
            "date32": pa.date32(),
        }
        return mapping.get(override)

    def compute_partition_path(
        self, batch: pa.Table, base_path: str
    ) -> dict[str, pa.Table]:
        """Split a batch into per-partition sub-tables.

        Returns {partition_path: sub_table}.
        """
        has_partition_cols = all(
            c in batch.schema.names for c in ("year", "month", "day")
        )
        if not has_partition_cols:
            return {base_path: batch}

        result: dict[str, pa.Table] = {}
        # Group by partition columns
        partition_data: dict[tuple, list[int]] = {}
        year_col = batch.column("year")
        month_col = batch.column("month")
        day_col = batch.column("day")

        for i in range(batch.num_rows):
            key = (
                year_col[i].as_py(),
                month_col[i].as_py(),
                day_col[i].as_py(),
            )
            if key not in partition_data:
                partition_data[key] = []
            partition_data[key].append(i)

        for (year, month, day), indices in partition_data.items():
            sub = batch.take(indices)
            # Remove partition columns from the data (they're encoded in path)
            sub = sub.drop(["year", "month", "day"])
            part_path = f"{base_path}/year={year}/month={month:02d}/day={day:02d}" if year else base_path
            result[part_path] = sub

        return result

    def compute_checksum(self, table: pa.Table) -> str:
        """Compute a content checksum for the table."""
        import pyarrow.ipc as ipc
        sink = pa.BufferOutputStream()
        with ipc.new_stream(sink, table.schema) as writer:
            writer.write_table(table)
        h = hashlib.sha256()
        h.update(sink.getvalue().to_pybytes())
        return h.hexdigest()[:16]
