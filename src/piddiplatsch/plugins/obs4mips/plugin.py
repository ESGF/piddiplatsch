from __future__ import annotations

from piddiplatsch.core.plugin import PluginSpec


def make_processor(**kwargs):
    from .processor import Obs4MIPsProcessor

    return Obs4MIPsProcessor(**kwargs)


plugin = PluginSpec(
    name="obs4mips",
    project_ids=("obs4MIPs",),
    make_processor=make_processor,
    description="obs4MIPs data processing plugin",
)
