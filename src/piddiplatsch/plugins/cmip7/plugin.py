from __future__ import annotations

from piddiplatsch.core.plugin import PluginSpec


def make_processor(**kwargs):
    from .processor import CMIP7Processor

    return CMIP7Processor(**kwargs)


def citation_dataset_id(item_id: str) -> str | None:
    """CMIP7 citation IDs omit the optional DRS prefix and dataset details."""
    parts = item_id.removeprefix("MIP-DRS7.").split(".")
    if len(parts) < 6 or parts[0] != "CMIP7":
        return None
    return ".".join(parts[:5])


plugin = PluginSpec(
    name="cmip7",
    project_ids=("CMIP7",),
    make_processor=make_processor,
    description="CMIP7 data processing plugin",
    citation_dataset_id=citation_dataset_id,
)
