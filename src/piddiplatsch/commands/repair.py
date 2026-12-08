"""Preview or repair catalog index metadata for a registered project."""

import sqlite3
from dataclasses import dataclass

import click

from piddiplatsch.commands.base import Command
from piddiplatsch.config import config
from piddiplatsch.exceptions import CatalogError
from piddiplatsch.runners.repair import repair_catalog


@dataclass(kw_only=True)
class RepairCommand(Command):
    project: str
    apply: bool = False

    def execute(self) -> None:
        try:
            counts = repair_catalog(config, self.project, apply=self.apply)
        except (CatalogError, ValueError, OSError, RuntimeError, sqlite3.Error) as exc:
            raise click.ClickException(str(exc)) from exc
        click.echo(f"Catalog items checked: {counts['items']:,}.")
        if self.apply:
            click.echo(f"Repaired catalog indexes: {counts['changed']:,}.")
        else:
            click.echo(f"Catalog indexes needing repair: {counts['changed']:,}.")
            click.echo(
                "Preview only. Stop harvest and sync, then add --apply to repair."
            )
        click.echo(
            "STAC items, work history, Kafka checkpoints and publication state are preserved."
        )
