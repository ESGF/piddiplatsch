from __future__ import annotations

from piddiplatsch.core.plugin import PluginSpec


def make_processor(**kwargs):
    from .processor import CMIP6PlusProcessor

    return CMIP6PlusProcessor(**kwargs)


def citation_dataset_id(item_id: str) -> str | None:
    """CMIP6Plus citations omit members and variable-level DRS components."""
    parts = item_id.split(".")
    if len(parts) < 6 or parts[0] != "CMIP6Plus":
        return None
    return ".".join(parts[:5])


plugin = PluginSpec(
    name="cmip6plus",
    project_ids=("CMIP6Plus",),
    make_processor=make_processor,
    description="CMIP6Plus data processing plugin",
    citation_dataset_id=citation_dataset_id,
)
