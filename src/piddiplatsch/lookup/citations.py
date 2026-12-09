"""Resolve experiment-level DOIs from an injected local catalog snapshot."""

from piddiplatsch.catalog.base import BaseCatalogReader
from piddiplatsch.core.registry import get_plugin


class CitationLookup:
    """Look up citation IDs supplied by project plugins.

    Member, variable, grid, and dataset version are outside citation granularity.
    The caller owns the reader; this adapter never opens connections or networks.
    """

    def __init__(self, project: str, reader: BaseCatalogReader):
        self.plugin = get_plugin(project)
        self.reader = reader

    def find_doi(self, item_id: str) -> str | None:
        converter = self.plugin.citation_dataset_id
        if converter is None or not isinstance(item_id, str):
            return None
        citation_id = converter(item_id)
        return self.reader.find_citation(citation_id) if citation_id else None
