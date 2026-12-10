"""Point d'entrée de l'ingestion : une source, un run, des fichiers dans Bronze."""

from __future__ import annotations

from .bronze import BronzeRun, StoredFile
from .config import IngestConfig
from .connectors import create


def ingest_source(config: IngestConfig, source_id: str, run_id: str) -> list[StoredFile]:
    source = config.source(source_id)
    connector = create(source.connector, source.source_id, source.options)
    return connector.fetch(BronzeRun(config.bronze_root, source.source_id, run_id))
