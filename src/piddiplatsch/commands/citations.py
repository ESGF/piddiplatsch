"""Commands for the local DOI citation cache."""

import sqlite3
from dataclasses import dataclass

import click
import requests

from piddiplatsch.citations import update_citations
from piddiplatsch.commands.base import Command
from piddiplatsch.exceptions import CatalogError


@dataclass(kw_only=True)
class CitationsUpdateCommand(Command):
    def execute(self):
        try:
            counts = update_citations()
        except (
            OSError,
            ValueError,
            RuntimeError,
            sqlite3.Error,
            CatalogError,
            requests.RequestException,
        ) as exc:
            raise click.ClickException(f"Citation cache update failed: {exc}") from exc
        if counts is None:
            click.echo("Citation cache updates disabled (citations.enabled = false).")
        else:
            click.echo(
                f"Citation cache updated: {counts['doi_records']} DOI record(s) from {counts['total_records']} citation(s); "
                f"{counts['added']} new, {counts['updated']} changed, {counts['unchanged']} unchanged, {counts['missing']} missing (retained)."
            )
            click.echo(
                f"Catalog citation scan: {counts['scanned']} item(s), {counts['matched']} match(es), "
                f"{counts['queued']} new refresh request(s). Sync maps and publishes queued dataset Handles."
            )
