from __future__ import annotations

from piddiplatsch.core.plugin import PluginSpec


def make_processor(**kwargs):
    from .processor import CMIP6Processor

    return CMIP6Processor(**kwargs)


def citation_dataset_id(item_id: str) -> str | None:
    """CMIP6 citations cover the project/model contribution to an experiment."""
    parts = item_id.split(".")
    if len(parts) < 6 or parts[0] != "CMIP6":
        return None
    return ".".join(parts[:5])


plugin = PluginSpec(
    name="cmip6",
    project_ids=("CMIP6",),
    make_processor=make_processor,
    description="CMIP6 data processing plugin",
    citation_dataset_id=citation_dataset_id,
)
