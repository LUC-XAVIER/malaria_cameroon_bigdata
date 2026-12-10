"""Ligne de commande.

    python -m malaria_ingest --config config/sources.yaml --source who_malaria_est_cases
    python -m malaria_ingest --config config/sources.yaml --all --run-id 20261210T120000Z
    python -m malaria_ingest --verify data/bronze/who_malaria_est_cases/20261210T120000Z

Affiche un objet JSON par fichier écrit. Code de sortie : 0 si tout réussit,
1 si au moins une source échoue (ou si la vérification trouve un écart),
2 si la configuration est invalide.
"""

from __future__ import annotations

import argparse
import json
import sys

from .bronze import new_run_id, verify_run
from .config import load_config
from .errors import ConfigError, IngestionError
from .runner import ingest_source


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="malaria_ingest", description="Ingestion des sources vers Bronze")
    parser.add_argument("--config", help="fichier YAML des sources")
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--source", action="append", help="source à ingérer (répétable)")
    group.add_argument("--all", action="store_true", help="ingérer toutes les sources du YAML")
    group.add_argument("--verify", metavar="DOSSIER_RUN", help="revérifier les SHA-256 d'un run Bronze")
    parser.add_argument("--run-id", help="identifiant du run (défaut : horodatage UTC)")
    args = parser.parse_args(argv)

    if args.verify:
        problems = verify_run(args.verify)
        for p in problems:
            print(f"KO : {p}", file=sys.stderr)
        if not problems:
            print(f"OK : toutes les empreintes de {args.verify} sont conformes")
        return 1 if problems else 0

    if not args.config:
        parser.error("--config est obligatoire avec --source ou --all")
    try:
        config = load_config(args.config)
        sources = sorted(config.sources) if args.all else args.source
        for s in sources:
            config.source(s)  # vérifie que toutes les sources existent avant de commencer
    except ConfigError as exc:
        print(f"ERREUR de configuration : {exc}", file=sys.stderr)
        return 2

    run_id = args.run_id or new_run_id()
    failures = 0
    for source_id in sources:
        try:
            for f in ingest_source(config, source_id, run_id):
                print(json.dumps({"source_id": f.source_id, "run_id": f.run_id, "path": str(f.path),
                                  "size_bytes": f.size_bytes, "sha256": f.sha256, "origin": f.origin,
                                  **f.extra}, ensure_ascii=False))
        except IngestionError as exc:
            failures += 1
            print(f"ERREUR : {exc}", file=sys.stderr)
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
