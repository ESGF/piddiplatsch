from __future__ import annotations

from piddiplatsch.core.plugin import PluginSpec


def make_processor(**kwargs):
    raise ValueError(
        "Project 'obs4mips' is catalog-only; PID mapping is not implemented"
    )


def catalog_index(item_id: str) -> tuple[str, int]:
    """Keep opaque item identities without assuming dataset/version conventions."""
    return item_id, 0


plugin = PluginSpec(
    name="obs4mips",
    project_ids=("obs4MIPs",),
    make_processor=make_processor,
    description="obs4MIPs catalog-only placeholder; PID mapping is not implemented",
    catalog_index=catalog_index,
    mapping_enabled=False,
)
