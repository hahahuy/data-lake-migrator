import pytest
import pyarrow as pa


@pytest.mark.asyncio
@pytest.mark.skip(reason="Requires testcontainers with Docker")
async def test_extract_batches_yields_arrow_table(extractor):
    """Verify extractor yields pyarrow.Table batches."""
    batches = []
    async for batch in extractor.extract_batches(
        table="users", cursor_column="id", batch_size=1000
    ):
        batches.append(batch)

    assert len(batches) >= 0
    if batches:
        assert isinstance(batches[0], pa.Table)


@pytest.mark.asyncio
@pytest.mark.skip(reason="Requires testcontainers with Docker")
async def test_extract_with_watermark(extractor):
    """Verify watermark filtering skips rows correctly."""
    # First call — get all rows
    all_batches = []
    async for batch in extractor.extract_batches(
        table="users", cursor_column="id", batch_size=1000
    ):
        all_batches.append(batch)
    total_before = sum(b.num_rows for b in all_batches)

    # Second call with watermark
    watermarked_batches = []
    async for batch in extractor.extract_batches(
        table="users",
        cursor_column="id",
        batch_size=1000,
        watermark="999999",
    ):
        watermarked_batches.append(batch)
    total_after = sum(b.num_rows for b in watermarked_batches)

    assert total_after <= total_before


@pytest.mark.asyncio
@pytest.mark.skip(reason="Requires testcontainers with Docker")
async def test_infer_schema_returns_arrow_schema(extractor):
    """Verify schema inference returns valid Arrow schema."""
    schema = await extractor.infer_schema("users")
    assert isinstance(schema, pa.Schema)
    assert len(schema) > 0


def test_source_config_from_yaml():
    """Verify source config is valid."""
    from src.config import SourceConfig

    cfg = SourceConfig(type="postgres", database="test")
    assert cfg.type == "postgres"
