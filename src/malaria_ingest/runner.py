"""Point d'entrée de l'ingestion : une source, un run, des fichiers et un manifeste dans Bronze.

Le manifeste ``manifest.json`` est écrit **dans tous les cas**, y compris en cas
d'échec : il garde la trace des fichiers déjà écrits, de chaque tentative HTTP
et de l'erreur finale.
"""

from __future__ import annotations

from typing import Any

from . import __version__
from .bronze import BronzeRun, StoredFile, sha256_of, utc_now
from .config import IngestConfig, SourceConfig
from .connectors import Connector, create
from .errors import BronzeWriteError

MANIFEST_VERSION = 1


def _verify(files: list[StoredFile], source_id: str) -> None:
    """Relit chaque fichier écrit et compare son SHA-256 à celui calculé pendant l'écriture."""
    for f in files:
        actual = sha256_of(f.path)
        if actual != f.sha256:
            raise BronzeWriteError(f"[{source_id}] empreinte incohérente pour {f.path.name} : "
                                   f"écrit {f.sha256}, relu {actual}")


def build_manifest(source: SourceConfig, connector: Connector, run_id: str, started_at: str,
                   error: BaseException | None) -> dict[str, Any]:
    files = [{"name": f.path.name, "size_bytes": f.size_bytes, "sha256": f.sha256,
              "origin": f.origin, "retrieved_at": f.retrieved_at, **f.extra} for f in connector.files]
    records = [f["records"] for f in files if f.get("records") is not None]
    return {
        "manifest_version": MANIFEST_VERSION,
        "source_id": source.source_id,
        "run_id": run_id,
        "connector": source.connector,
        "status": "failed" if error else "success",
        "error": f"{type(error).__name__}: {error}" if error else None,
        "started_at": started_at,
        "finished_at": utc_now(),
        "licence": source.licence,
        "citation": source.citation,
        "options": connector.public_options(),
        "sha256_verified": error is None,
        "totals": {"files": len(files), "size_bytes": sum(f["size_bytes"] for f in files),
                   "records": sum(records) if records else None,
                   "http_attempts": len(connector.trace),
                   "http_retries": sum(1 for t in connector.trace if t.get("outcome") == "retry")},
        "files": files,
        "attempts": connector.trace,
        "tool": {"name": "malaria_ingest", "version": __version__},
    }


def ingest_source(config: IngestConfig, source_id: str, run_id: str) -> list[StoredFile]:
    source = config.source(source_id)
    connector = create(source.connector, source.source_id, source.options)
    bronze = BronzeRun(config.bronze_root, source.source_id, run_id)
    started_at = utc_now()
    error: BaseException | None = None
    try:
        connector.fetch(bronze)
        _verify(connector.files, source.source_id)
    except Exception as exc:  # noqa: BLE001 — l'échec est tracé puis relancé
        error = exc
    bronze.write_manifest(build_manifest(source, connector, run_id, started_at, error))
    if error is not None:
        raise error
    return connector.files
