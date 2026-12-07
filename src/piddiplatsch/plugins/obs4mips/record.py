from __future__ import annotations

from typing import Any

from piddiplatsch.core.project_records import (
    BaseProjectRecord,
    ProjectDatasetRecord,
    ProjectFileRecord,
    extract_project_asset_records,
)
from piddiplatsch.plugins.obs4mips.model import (
    Obs4MIPsDatasetModel,
    Obs4MIPsFileModel,
)


class BaseObs4MIPsRecord(BaseProjectRecord):
    plugin_name = "obs4mips"


class Obs4MIPsFileRecord(ProjectFileRecord, BaseObs4MIPsRecord):
    tracking_id_fields = ("obs4mips:tracking_id",)
    dataset_pid_fields = ("obs4mips:pid",)
    file_model = Obs4MIPsFileModel


class Obs4MIPsDatasetRecord(ProjectDatasetRecord, BaseObs4MIPsRecord):
    dataset_pid_fields = ("obs4mips:pid",)
    dataset_model = Obs4MIPsDatasetModel
    file_record = Obs4MIPsFileRecord


def extract_asset_records(
    item: dict[str, Any], exclude_keys: list[str] | None = None
) -> list[Obs4MIPsFileRecord]:
    return list(extract_project_asset_records(item, Obs4MIPsFileRecord, exclude_keys))


__all__ = [
    "Obs4MIPsDatasetRecord",
    "Obs4MIPsFileRecord",
    "extract_asset_records",
]
