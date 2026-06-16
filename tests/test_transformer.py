"""Tests for the Transformer component."""

from datetime import datetime

import pyarrow as pa

from src.config import TableConfig
from src.transformer import Transformer


def test_transform_adds_partition_columns():
    """Verify partition columns (year, month, day) are added from timestamp columns."""
    config = TableConfig(name="test", partition_key="created_at")
    transformer = Transformer(config)

    table = pa.table({
        "id": [1, 2, 3],
        "created_at": [
            datetime(2026, 6, 15, 10, 30, 0),
            datetime(2026, 6, 16, 12, 0, 0),
            datetime(2025, 12, 1, 8, 0, 0),
        ],
    })

    result = transformer.transform(table)

    assert "year" in result.schema.names
    assert "month" in result.schema.names
    assert "day" in result.schema.names
    assert result.column("year")[0].as_py() == 2026
    assert result.column("month")[0].as_py() == 6
    assert result.column("day")[0].as_py() == 15


def test_transform_without_timestamp():
    """Verify transform works on tables without timestamp columns."""
    config = TableConfig(name="test", partition_key="id")
    transformer = Transformer(config)

    table = pa.table({"id": [1, 2], "name": ["a", "b"]})
    result = transformer.transform(table)

    assert "year" not in result.schema.names
    assert result.num_rows == 2


def test_schema_drift_new_column():
    """Verify new column detection works."""
    config = TableConfig(name="test")
    transformer = Transformer(config)

    old_schema = pa.schema([pa.field("id", pa.int64()), pa.field("name", pa.string())])
    new_schema = pa.schema([
        pa.field("id", pa.int64()),
        pa.field("name", pa.string()),
        pa.field("email", pa.string()),
    ])

    transformer.set_previous_schema(old_schema)
    events = transformer.detect_schema_drift(new_schema)

    assert len(events) == 1
    assert events[0]["type"] == "new_column"
    assert events[0]["column"] == "email"


def test_schema_drift_breaking_type():
    """Verify breaking type changes raise error."""
    config = TableConfig(name="test")
    transformer = Transformer(config)

    old_schema = pa.schema([pa.field("id", pa.int64())])
    new_schema = pa.schema([pa.field("id", pa.string())])

    transformer.set_previous_schema(old_schema)
    events = transformer.detect_schema_drift(new_schema)

    assert len(events) == 1
    assert events[0]["type"] == "breaking_type_change"


def test_schema_drift_safe_widening():
    """Verify int32 -> int64 widening is not flagged as breaking."""
    config = TableConfig(name="test")
    transformer = Transformer(config)

    old_schema = pa.schema([pa.field("count", pa.int32())])
    new_schema = pa.schema([pa.field("count", pa.int64())])

    transformer.set_previous_schema(old_schema)
    events = transformer.detect_schema_drift(new_schema)

    assert len(events) == 0


def test_compute_partition_path():
    """Verify partition splitting works."""
    config = TableConfig(name="test", partition_key="created_at")
    transformer = Transformer(config)

    table = pa.table({
        "id": [1, 2],
        "created_at": [
            datetime(2026, 6, 15, 10, 0, 0),
            datetime(2026, 6, 16, 12, 0, 0),
        ],
    })
    transformed = transformer.transform(table)
    partitions = transformer.compute_partition_path(transformed, "test")

    assert len(partitions) == 2
    paths = list(partitions.keys())
    assert any("year=2026" in p for p in paths)
    assert any("day=15" in p for p in paths)
    assert any("day=16" in p for p in paths)


def test_compute_checksum():
    """Verify checksum is deterministic."""
    config = TableConfig(name="test")
    transformer = Transformer(config)

    table = pa.table({"id": [1, 2], "val": ["a", "b"]})
    cksum1 = transformer.compute_checksum(table)
    cksum2 = transformer.compute_checksum(table)

    assert cksum1 == cksum2
    assert len(cksum1) == 16


def test_schema_override_jsonb():
    """Verify JSONB override maps to string."""
    config = TableConfig(
        name="test",
        schema_overrides={"metadata": "jsonb_to_string"},
    )
    transformer = Transformer(config)

    table = pa.table({
        "id": [1],
        "metadata": [{"key": "value"}],
    })
    result = transformer.transform(table)

    # The metadata field should have been cast to string
    assert pa.types.is_string(result.schema.field("metadata").type)
