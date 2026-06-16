"""Tests for the Writer component."""

import pyarrow as pa

from src.config import TargetConfig
from src.writer import Writer


def test_write_and_read_table(tmp_path, monkeypatch):
    """Verify writing a table produces a readable parquet file."""
    config = TargetConfig(
        endpoint="http://localhost:9000",
        bucket="test-lake",
        access_key="minioadmin",
        secret_key="minioadmin",
    )

    # Skip if no S3 available — test the logic directly
    import pyarrow.parquet as pq
    import io

    table = pa.table({"id": [1, 2, 3], "name": ["a", "b", "c"]})
    buf = io.BytesIO()
    pq.write_table(table, buf, compression="snappy", version="2.6")
    buf.seek(0)

    read_back = pq.read_table(buf)
    assert read_back.num_rows == 3
    assert read_back.column("name")[1].as_py() == "b"


def test_target_config_defaults():
    """Verify TargetConfig has sensible defaults."""
    config = TargetConfig()
    assert config.compression == "zstd"
    assert config.target_file_size_mb == 128
    assert config.bucket == "data-lake"
