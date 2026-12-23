"""Registre des connecteurs : associe le nom donné dans le YAML à une classe."""

from __future__ import annotations

from typing import Any, Mapping

from ..errors import ConfigError
from .base import Connector

_REGISTRY: dict[str, type[Connector]] = {}


def register(cls: type[Connector]) -> type[Connector]:
    """Décorateur : rend un connecteur utilisable depuis le YAML via son attribut ``type``."""
    name = getattr(cls, "type", None)
    if not name:
        raise TypeError(f"{cls.__name__} doit définir l'attribut 'type'")
    if name in _REGISTRY and _REGISTRY[name] is not cls:
        raise TypeError(f"Connecteur '{name}' déjà enregistré par {_REGISTRY[name].__name__}")
    _REGISTRY[name] = cls
    return cls


def available() -> list[str]:
    return sorted(_REGISTRY)


def create(connector_type: str, source_id: str, options: Mapping[str, Any] | None) -> Connector:
    try:
        cls = _REGISTRY[connector_type]
    except KeyError:
        raise ConfigError(
            f"[{source_id}] connecteur inconnu : '{connector_type}'. "
            f"Connecteurs disponibles : {', '.join(available())}"
        ) from None
    return cls(source_id, options)
