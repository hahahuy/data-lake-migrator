from abc import ABC, abstractmethod
from typing import AsyncIterator

import pyarrow as pa


class Extractor(ABC):
    """Abstract base for cursor-based batch extraction from a source database."""

    @abstractmethod
    async def connect(self) -> None:
        ...

    @abstractmethod
    async def disconnect(self) -> None:
        ...

    @abstractmethod
    async def extract_batches(
        self,
        table: str,
        cursor_column: str,
        batch_size: int,
        watermark: str | None = None,
    ) -> AsyncIterator[pa.Table]:
        """Yield batches of rows as Arrow tables, ordered by cursor_column.

        If watermark is provided, only rows where cursor_column > watermark
        are yielded (for resumable extraction).
        """
        ...

    @abstractmethod
    async def count_rows(
        self, table: str, cursor_column: str, watermark: str | None = None
    ) -> int:
        ...

    @abstractmethod
    async def get_max_cursor(self, table: str, cursor_column: str) -> str:
        ...

    @abstractmethod
    async def infer_schema(self, table: str) -> pa.Schema:
        ...
