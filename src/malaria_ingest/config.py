"""Lecture et validation du fichier YAML des sources.

Format attendu :

    bronze_root: data/bronze          # facultatif, défaut : data/bronze
    sources:
      <source_id>:
        connector: local_file | http_file
        options: { ... }              # dépend du connecteur
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml

from .bronze import check_id
from .errors import BronzeWriteError, ConfigError

DEFAULT_BRONZE_ROOT = "data/bronze"


@dataclass(frozen=True)
class SourceConfig:
    source_id: str
    connector: str
    options: dict[str, Any] = field(default_factory=dict)
    licence: str | None = None    # recopiée dans le manifeste (voir docs/sources.md)
    citation: str | None = None


@dataclass(frozen=True)
class IngestConfig:
    bronze_root: Path
    sources: dict[str, SourceConfig]

    def source(self, source_id: str) -> SourceConfig:
        try:
            return self.sources[source_id]
        except KeyError:
            raise ConfigError(
                f"source inconnue : '{source_id}'. Sources déclarées : {', '.join(sorted(self.sources))}"
            ) from None


def load_config(path: str | os.PathLike) -> IngestConfig:
    path = Path(path)
    try:
        raw = yaml.safe_load(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        raise ConfigError(f"fichier de configuration introuvable : {path}") from None
    except yaml.YAMLError as exc:
        raise ConfigError(f"YAML invalide dans {path} : {exc}") from exc

    if not isinstance(raw, dict) or not isinstance(raw.get("sources"), dict) or not raw["sources"]:
        raise ConfigError(f"{path} : la clé 'sources' doit contenir au moins une source")

    sources = {}
    for source_id, spec in raw["sources"].items():
        try:
            check_id(str(source_id), "source_id")
        except BronzeWriteError as exc:
            raise ConfigError(f"{path} : {exc}") from None
        if not isinstance(spec, dict):
            raise ConfigError(f"{path} : la source '{source_id}' doit être un dictionnaire")
        unknown = set(spec) - {"connector", "options", "licence", "citation"}
        if unknown:
            raise ConfigError(f"{path} : source '{source_id}' : clé(s) inconnue(s) {sorted(unknown)} "
                              "(attendu : connector, options, licence, citation)")
        if not spec.get("connector"):
            raise ConfigError(f"{path} : source '{source_id}' : la clé 'connector' est obligatoire")
        options = spec.get("options") or {}
        if not isinstance(options, dict):
            raise ConfigError(f"{path} : source '{source_id}' : 'options' doit être un dictionnaire")
        sources[str(source_id)] = SourceConfig(str(source_id), str(spec["connector"]), options,
                                               spec.get("licence"), spec.get("citation"))

    return IngestConfig(Path(raw.get("bronze_root") or DEFAULT_BRONZE_ROOT), sources)
