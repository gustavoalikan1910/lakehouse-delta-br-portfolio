"""Contratos de entrada e saida da API de Controle de Cargas."""

from datetime import datetime
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator


def _required_text(value: str) -> str:
    value = value.strip()
    if not value:
        raise ValueError("O campo nao pode ficar vazio.")
    return value


def _file_format(value: str) -> str:
    value = _required_text(value).lower()
    allowed = {"avro", "binaryfile", "csv", "delta", "json", "json_as_is", "json_exploded", "orc", "parquet", "text", "xml"}
    if value not in allowed:
        raise ValueError(f"Formato nao suportado: {value}.")
    return value


class ObjectCreate(BaseModel):
    nm_object_schema: str = Field(max_length=128)
    nm_object: str = Field(max_length=128)
    fl_object_enabled: bool = True

    _validate_schema = field_validator("nm_object_schema")(_required_text)
    _validate_table = field_validator("nm_object")(_required_text)


class ObjectUpdate(BaseModel):
    nm_object_schema: str | None = Field(default=None, max_length=128)
    nm_object: str | None = Field(default=None, max_length=128)
    fl_object_enabled: bool | None = None

    _validate_schema = field_validator("nm_object_schema")(_required_text)
    _validate_table = field_validator("nm_object")(_required_text)


class ObjectRead(ObjectCreate):
    model_config = ConfigDict(from_attributes=True)
    id_object: int
    dt_object_updated: datetime


class InstanceCreate(BaseModel):
    id_object: int = Field(gt=0)
    nm_stage: Literal["raw", "silver", "gold"]
    id_instance_type: int = Field(gt=0)
    nm_instance_type: str = Field(max_length=100)
    nm_source_format: str = "json"
    ds_source_path: str
    ds_checkpoint_location: str
    ds_schema_location: str
    ds_target_path: str | None = None
    ds_key_columns: str | None = None
    ds_transform_rule: str = "identity"
    fl_instance_enabled: bool = True

    _validate_type = field_validator("nm_instance_type")(_required_text)
    _validate_file_format = field_validator("nm_source_format")(_file_format)
    _validate_input = field_validator("ds_source_path")(_required_text)
    _validate_checkpoint = field_validator("ds_checkpoint_location")(_required_text)
    _validate_schema_path = field_validator("ds_schema_location")(_required_text)
    _validate_transform = field_validator("ds_transform_rule")(_required_text)

    @field_validator("ds_target_path", "ds_key_columns")
    @classmethod
    def normalize_optional_text(cls, value: str | None) -> str | None:
        return value.strip() if value and value.strip() else None


class InstanceUpdate(BaseModel):
    nm_stage: Literal["raw", "silver", "gold"] | None = None
    id_instance_type: int | None = Field(default=None, gt=0)
    nm_instance_type: str | None = Field(default=None, max_length=100)
    nm_source_format: str | None = None
    ds_source_path: str | None = None
    ds_checkpoint_location: str | None = None
    ds_schema_location: str | None = None
    ds_target_path: str | None = None
    ds_key_columns: str | None = None
    ds_transform_rule: str | None = None
    fl_instance_enabled: bool | None = None

    _validate_type = field_validator("nm_instance_type")(_required_text)
    _validate_file_format = field_validator("nm_source_format")(_file_format)
    _validate_input = field_validator("ds_source_path")(_required_text)
    _validate_checkpoint = field_validator("ds_checkpoint_location")(_required_text)
    _validate_schema_path = field_validator("ds_schema_location")(_required_text)
    _validate_transform = field_validator("ds_transform_rule")(_required_text)

    @field_validator("ds_target_path", "ds_key_columns")
    @classmethod
    def normalize_optional_text(cls, value: str | None) -> str | None:
        return value.strip() if value and value.strip() else None


class InstanceRead(InstanceCreate):
    model_config = ConfigDict(from_attributes=True)
    id_instance: int
    dt_instance_updated: datetime
