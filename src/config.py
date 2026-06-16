from pathlib import Path
from typing import Any, Dict, List, Literal, Optional

import yaml
from pydantic import BaseModel, Field


class SourceConfig(BaseModel):
    type: Literal["postgres", "mysql", "sqlite"]
    host: str = "localhost"
    port: int = 5432
    database: str = ""
    user: str = ""
    password: str = ""


class TableConfig(BaseModel):
    name: str
    partition_key: str = "created_at"
    cursor_key: str = "id"
    batch_size: int = 10000
    schema_overrides: Dict[str, str] = Field(default_factory=dict)


class TargetConfig(BaseModel):
    type: Literal["s3"] = "s3"
    endpoint: str = "http://localhost:9000"
    region: str = "us-east-1"
    bucket: str = "data-lake"
    access_key: str = ""
    secret_key: str = ""
    compression: str = "zstd"
    target_file_size_mb: int = 128


class PipelineConfig(BaseModel):
    source: SourceConfig
    tables: List[TableConfig]
    target: TargetConfig

    @classmethod
    def from_yaml(cls, path: str | Path) -> "PipelineConfig":
        path = Path(path)
        raw = yaml.safe_load(path.read_text())
        return cls.model_validate(raw)
