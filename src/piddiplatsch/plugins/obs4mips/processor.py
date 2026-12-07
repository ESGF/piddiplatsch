from piddiplatsch.core.project_processing import StacProjectProcessor
from piddiplatsch.plugins.obs4mips.record import (
    Obs4MIPsDatasetRecord,
    Obs4MIPsFileRecord,
)


class Obs4MIPsProcessor(StacProjectProcessor):
    plugin_name = "obs4mips"
    dataset_record = Obs4MIPsDatasetRecord
    file_record = Obs4MIPsFileRecord


__all__ = ["Obs4MIPsProcessor"]
