"""
Prefect flow for the Data Lake Migration Toolkit.

Usage:
    python -m src.flow --config pipeline.yaml
"""

import argparse
import asyncio
import logging
from pathlib import Path

import pyarrow as pa
from prefect import flow, task
from prefect.logging import get_run_logger

from src.config import PipelineConfig
from src.checkpointer import Checkpointer
from src.extractors.postgres import PostgresExtractor
from src.transformer import Transformer, SchemaDriftError
from src.writer import Writer
from src.verifier import Verifier

logger = logging.getLogger(__name__)


@task(retries=3, retry_delay_seconds=[1, 4, 16])
async def init_checkpoint(table_name: str, cursor_column: str, db_path: str = "migration_state.db") -> str | None:
    async with Checkpointer(db_path) as cp:
        watermark = await cp.get_watermark(table_name)
        if watermark:
            get_run_logger().info(f"Resuming {table_name} from watermark {watermark}")
        else:
            get_run_logger().info(f"Starting fresh migration for {table_name}")
        return watermark


@task(retries=3, retry_delay_seconds=[1, 4, 16])
async def extract_and_transform_batch(
    extractor, transformer, table_config, watermark, batch_index: int
) -> tuple[dict | None, str | None]:
    """Extract a single batch, transform it, and return tables per partition.

    Returns (partition_dict, checksum) or (None, None) if no more data.
    """
    logger = get_run_logger()

    async for batch in extractor.extract_batches(
        table=table_config.name,
        cursor_column=table_config.cursor_key,
        batch_size=table_config.batch_size,
        watermark=watermark,
    ):
        if batch.num_rows == 0:
            return None, None

        # Transform
        transformed = transformer.transform(batch)

        # Check schema drift
        events = transformer.detect_schema_drift(transformed.schema)
        for event in events:
            if event["type"] == "breaking_type_change":
                raise SchemaDriftError(
                    f"Breaking schema change in {table_config.name}: "
                    f"{event['column']} changed from "
                    f"{event['previous_type']} to {event['new_type']}"
                )

        # Compute checksum
        checksum = transformer.compute_checksum(transformed)

        # Split into partitions
        partitions = transformer.compute_partition_path(
            transformed, f"{table_config.name}"
        )

        return partitions, checksum

    return None, None


@task(retries=2, retry_delay_seconds=[2, 8])
async def write_partition(writer, partition_path: str, table: "pa.Table", file_index: int) -> list[str]:
    return writer.write_file_batches(
        table,
        partition_path,
        max_size_bytes=128 * 1024 * 1024,
    )


@task
async def update_watermark(table_name: str, cursor_column: str, watermark: str, db_path: str = "migration_state.db"):
    async with Checkpointer(db_path) as cp:
        await cp.set_watermark(table_name, cursor_column, watermark)


async def migrate_table(table_config, extractor, transformer, writer, checkpointer_path, base_path):
    """Migrate a single table from source to lake."""
    logger = get_run_logger()

    watermark = await init_checkpoint.fn(
        table_config.name, table_config.cursor_key, checkpointer_path
    )

    batch_index = 0
    while True:
        result, checksum = await extract_and_transform_batch.fn(
            extractor, transformer, table_config, watermark, batch_index
        )
        if result is None:
            break

        for partition_path, sub_table in result.items():
            if sub_table.num_rows == 0:
                continue
            keys = await write_partition.fn(writer, partition_path, sub_table, batch_index)
            if keys:
                async with Checkpointer(checkpointer_path) as cp:
                    await cp.record_partition(
                        table_config.name, partition_path, sub_table.num_rows, checksum or ""
                    )

        # Update watermark with max cursor value
        max_cursor = await extractor.get_max_cursor(table_config.name, table_config.cursor_key)
        await update_watermark.fn(
            table_config.name, table_config.cursor_key, max_cursor, checkpointer_path
        )
        watermark = max_cursor
        batch_index += 1

    logger.info(f"Completed migration for {table_config.name}")


async def verify_table(table_config, extractor, writer, verifier, base_path):
    """Verify a single table's data integrity."""
    logger = get_run_logger()

    # Get all partition files from the lake
    files = writer.list_partition_files(table_config.name, f"{table_config.name}/")
    if not files:
        logger.warning(f"No files found for {table_config.name}, skipping verification")
        return

    # Compute lake checksums
    lake_checksums = verifier.compute_lake_checksums(files, table_config.cursor_key)

    # Compute source checksums
    source_checksums = await verifier.compute_source_checksums(
        extractor, table_config.name, table_config.cursor_key
    )

    # Diff
    report = verifier.diff_checksums(source_checksums, lake_checksums)
    report_path = verifier.write_report(table_config.name, report)

    logger.info(f"Verification for {table_config.name}: "
                f"source={report['source_count']}, lake={report['lake_count']}, "
                f"ok={report['checksum_ok']}")
    logger.info(f"Report written to {report_path}")

    if not report["checksum_ok"]:
        logger.warning(f"Integrity issues found in {table_config.name}: "
                       f"{len(report['missing_rows'])} missing, "
                       f"{len(report['extra_rows'])} extra, "
                       f"{len(report['corrupted_rows'])} corrupted")


@flow(name="data-lake-migration")
async def migrate_pipeline(config_path: str = "pipeline.yaml"):
    """Main Prefect flow: extract all configured tables, write as Parquet, verify."""
    config = PipelineConfig.from_yaml(config_path)
    logger = get_run_logger()

    checkpointer_path = "migration_state.db"
    base_path = f"{config.target.bucket}"

    # Initialize extractor
    if config.source.type == "postgres":
        extractor = PostgresExtractor(config.source)
    else:
        raise ValueError(f"Unsupported source type: {config.source.type}")

    await extractor.connect()
    writer = Writer(config.target)
    verifier = Verifier()

    try:
        # Phase 1: Migrate each table
        for table_config in config.tables:
            transformer = Transformer(table_config)
            transformer.set_schema_events_dir(f"_schema_events/{table_config.name}")

            logger.info(f"Starting migration for {table_config.name}")
            await migrate_table(
                table_config, extractor, transformer, writer, checkpointer_path, base_path
            )

        # Phase 2: Verify each table (in parallel)
        verify_tasks = []
        for table_config in config.tables:
            task_ref = verify_table(table_config, extractor, writer, verifier, base_path)
            verify_tasks.append(task_ref)

        if verify_tasks:
            await asyncio.gather(*verify_tasks)

    finally:
        await extractor.disconnect()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Data Lake Migration Toolkit")
    parser.add_argument(
        "--config", default="pipeline.yaml", help="Path to pipeline config YAML"
    )
    args = parser.parse_args()

    asyncio.run(migrate_pipeline(args.config))
