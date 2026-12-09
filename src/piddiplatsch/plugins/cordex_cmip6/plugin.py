from __future__ import annotations

from piddiplatsch.core.plugin import PluginSpec


def make_processor(**kwargs):
    from .processor import CordexCMIP6Processor

    return CordexCMIP6Processor(**kwargs)


def citation_dataset_id(item_id: str) -> str | None:
    """Use domain/institution/experiment/regional model, omitting the driver."""
    parts = item_id.split(".")
    if len(parts) < 9 or parts[0] != "CORDEX-CMIP6":
        return None
    return ".".join((parts[0], parts[1], parts[2], parts[3], parts[5], parts[7]))


plugin = PluginSpec(
    name="cordex-cmip6",
    project_ids=("CORDEX-CMIP6",),
    make_processor=make_processor,
    description="CORDEX-CMIP6 data processing plugin",
    citation_dataset_id=citation_dataset_id,
)
