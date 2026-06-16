"""Test fixtures using testcontainers for real PostgreSQL and MinIO integration tests."""

import asyncio
from typing import AsyncGenerator, Generator

import pytest
import pytest_asyncio
from testcontainers.postgres import PostgresContainer
from testcontainers.minio import MinioContainer

from src.config import SourceConfig, TargetConfig
from src.extractors.postgres import PostgresExtractor
from src.writer import Writer


@pytest.fixture(scope="session")
def postgres_container() -> Generator[PostgresContainer, None, None]:
    with PostgresContainer("postgres:16") as pg:
        yield pg


@pytest.fixture(scope="session")
def minio_container() -> Generator[MinioContainer, None, None]:
    with MinioContainer("minio/minio:latest") as m:
        yield m


@pytest.fixture
def source_config(postgres_container) -> SourceConfig:
    return SourceConfig(
        type="postgres",
        host=postgres_container.get_container_host_ip(),
        port=postgres_container.get_exposed_port(5432),
        database="test",
        user="test",
        password="test",
    )


@pytest.fixture
def target_config(minio_container) -> TargetConfig:
    return TargetConfig(
        endpoint=f"http://{minio_container.get_container_host_ip()}:{minio_container.get_exposed_port(9000)}",
        bucket="test-lake",
        access_key="minioadmin",
        secret_key="minioadmin",
    )


@pytest_asyncio.fixture
async def extractor(source_config) -> AsyncGenerator[PostgresExtractor, None]:
    ext = PostgresExtractor(source_config)
    await ext.connect()
    yield ext
    await ext.disconnect()


@pytest.fixture
def writer(target_config) -> Writer:
    return Writer(target_config)
