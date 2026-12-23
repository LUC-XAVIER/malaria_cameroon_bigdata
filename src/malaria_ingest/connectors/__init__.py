"""Connecteurs disponibles. Importer ce paquet enregistre tous les connecteurs."""

from .base import Connector
from .registry import available, create, register
from . import http_file, local_file, rest_api  # noqa: F401  (enregistrement via @register)

__all__ = ["Connector", "available", "create", "register"]
