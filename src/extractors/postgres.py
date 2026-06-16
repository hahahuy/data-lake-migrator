from typing import AsyncIterator

import asyncpg
import pyarrow as pa
from pyarrow import parquet as pq

from src.config import SourceConfig
from src.extractors.base import Extractor


class PostgresExtractor(Extractor):
    def __init__(self, config: SourceConfig):
        self._config = config
        self._pool: asyncpg.Pool | None = None

    async def connect(self) -> None:
        self._pool = await asyncpg.create_pool(
            host=self._config.host,
            port=self._config.port,
            database=self._config.database,
            user=self._config.user,
            password=self._config.password,
            min_size=2,
            max_size=4,
        )

    async def disconnect(self) -> None:
        if self._pool:
            await self._pool.close()

    async def extract_batches(
        self,
        table: str,
        cursor_column: str,
        batch_size: int,
        watermark: str | None = None,
    ) -> AsyncIterator[pa.Table]:
        async with self._pool.acquire() as conn:
            where = ""
            if watermark:
                if watermark.isdigit():
                    where = f"WHERE {cursor_column} > {watermark}"
                else:
                    where = f"WHERE {cursor_column} > '{watermark}'"

            cursor_name = f"extract_cur_{table}_{id(conn)}"
            async with conn.transaction():
                await conn.execute(
                    f"DECLARE {cursor_name} CURSOR FOR "
                    f"SELECT * FROM {table} {where} ORDER BY {cursor_column}"
                )

                while True:
                    rows = await conn.fetch(f"FETCH FORWARD {batch_size} FROM {cursor_name}")
                    if not rows:
                        break
                    yield self._rows_to_table(rows, table)

    async def count_rows(
        self, table: str, cursor_column: str, watermark: str | None = None
    ) -> int:
        async with self._pool.acquire() as conn:
            where = ""
            if watermark:
                if watermark.isdigit():
                    where = f"WHERE {cursor_column} > {watermark}"
                else:
                    where = f"WHERE {cursor_column} > '{watermark}'"
            result = await conn.fetchval(f"SELECT COUNT(*) FROM {table} {where}")
            return result or 0

    async def get_max_cursor(self, table: str, cursor_column: str) -> str:
        async with self._pool.acquire() as conn:
            result = await conn.fetchval(f"SELECT MAX({cursor_column}) FROM {table}")
            return str(result) if result is not None else "0"

    async def infer_schema(self, table: str) -> pa.Schema:
        async with self._pool.acquire() as conn:
            columns = await conn.fetch(
                """
                SELECT column_name, data_type, udt_name, ordinal_position
                FROM information_schema.columns
                WHERE table_name = $1
                ORDER BY ordinal_position
                """,
                table,
            )
            fields = []
            for col in columns:
                name = col["column_name"]
                pg_type = col["udt_name"]
                arrow_type = self._resolve_arrow_type(pg_type)
                fields.append(pa.field(name, arrow_type))
            return pa.schema(fields)

    def _resolve_arrow_type(self, pg_type: str) -> pa.DataType:
        oid_map = {
            "bool": pa.bool_(),
            "int8": pa.int64(),
            "int4": pa.int32(),
            "int2": pa.int16(),
            "text": pa.string(),
            "varchar": pa.string(),
            "float4": pa.float32(),
            "float8": pa.float64(),
            "numeric": pa.float64(),
            "jsonb": pa.string(),
            "uuid": pa.string(),
            "date": pa.date32(),
            "timestamp": pa.timestamp("us"),
            "timestamptz": pa.timestamp("us"),
        }
        return oid_map.get(pg_type, pa.string())

    def _rows_to_table(self, rows: list[asyncpg.Record], table: str) -> pa.Table:
        if not rows:
            return pa.table({})

        columns = list(rows[0].keys())
        arrays = {}
        for col in columns:
            values = [r[col] for r in rows]
            # Convert None to appropriate null representation
            arrays[col] = pa.array(values, type=self._infer_type_from_values(values))
        return pa.table(arrays)

    def _infer_type_from_values(self, values: list) -> pa.DataType:
        non_none = [v for v in values if v is not None]
        if not non_none:
            return pa.null()
        if all(isinstance(v, bool) for v in non_none):
            return pa.bool_()
        if all(isinstance(v, int) for v in non_none):
            return pa.int64()
        if all(isinstance(v, float) for v in non_none):
            return pa.float64()
        if all(isinstance(v, str) for v in non_none):
            return pa.string()
        if all(isinstance(v, bytes) for v in non_none):
            return pa.binary()
        return pa.string()
