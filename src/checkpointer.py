import asyncio
from datetime import datetime, timezone
from pathlib import Path

import aiosqlite


class Checkpointer:
    """SQLite-backed checkpoint store for resumable migration state."""

    def __init__(self, db_path: str | Path = "migration_state.db"):
        self._db_path = Path(db_path)
        self._conn: aiosqlite.Connection | None = None

    async def __aenter__(self):
        self._conn = await aiosqlite.connect(str(self._db_path))
        await self._conn.execute("""
            CREATE TABLE IF NOT EXISTS checkpoints (
                table_name TEXT PRIMARY KEY,
                cursor_column TEXT NOT NULL,
                last_watermark TEXT NOT NULL,
                last_updated TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        await self._conn.execute("""
            CREATE TABLE IF NOT EXISTS partition_manifest (
                table_name TEXT,
                partition_path TEXT,
                row_count INTEGER,
                checksum TEXT,
                migrated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        await self._conn.commit()
        return self

    async def __aexit__(self, *args):
        if self._conn:
            await self._conn.close()

    async def get_watermark(self, table_name: str) -> str | None:
        cursor = await self._conn.execute(
            "SELECT last_watermark FROM checkpoints WHERE table_name = ?",
            (table_name,),
        )
        row = await cursor.fetchone()
        return row[0] if row else None

    async def set_watermark(
        self, table_name: str, cursor_column: str, watermark: str | int
    ) -> None:
        await self._conn.execute(
            """INSERT INTO checkpoints (table_name, cursor_column, last_watermark, last_updated)
               VALUES (?, ?, ?, ?)
               ON CONFLICT(table_name) DO UPDATE SET
                   last_watermark = excluded.last_watermark,
                   last_updated = excluded.last_updated""",
            (table_name, cursor_column, str(watermark), datetime.now(timezone.utc).isoformat()),
        )
        await self._conn.commit()

    async def record_partition(
        self, table_name: str, partition_path: str, row_count: int, checksum: str
    ) -> None:
        await self._conn.execute(
            """INSERT INTO partition_manifest (table_name, partition_path, row_count, checksum)
               VALUES (?, ?, ?, ?)""",
            (table_name, partition_path, row_count, checksum),
        )
        await self._conn.commit()

    async def get_partitions(self, table_name: str) -> list[dict]:
        cursor = await self._conn.execute(
            "SELECT partition_path, row_count, checksum FROM partition_manifest WHERE table_name = ? ORDER BY migrated_at",
            (table_name,),
        )
        rows = await cursor.fetchall()
        return [
            {"partition_path": r[0], "row_count": r[1], "checksum": r[2]}
            for r in rows
        ]
