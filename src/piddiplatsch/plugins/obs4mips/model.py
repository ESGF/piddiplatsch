from piddiplatsch.core.handle_models import DatasetHandleModel, FileHandleModel


class Obs4MIPsDatasetModel(DatasetHandleModel):
    plugin_name = "obs4mips"


class Obs4MIPsFileModel(FileHandleModel):
    pass


__all__ = ["Obs4MIPsDatasetModel", "Obs4MIPsFileModel"]
