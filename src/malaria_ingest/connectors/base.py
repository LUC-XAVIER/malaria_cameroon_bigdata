"""Interface commune à tous les connecteurs."""

from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Any, ClassVar, Mapping

from ..bronze import BronzeRun, StoredFile
from ..errors import ConfigError


class Connector(ABC):
    """Un connecteur récupère les données brutes d'une source et les écrit dans Bronze.

    Pour créer un connecteur :
      1. hériter de ``Connector`` ;
      2. déclarer ``type`` (le nom utilisé dans le YAML), ``required`` et ``optional`` ;
      3. implémenter ``fetch`` ;
      4. décorer la classe avec ``@register``.
    """

    type: ClassVar[str]
    required: ClassVar[frozenset[str]] = frozenset()
    optional: ClassVar[frozenset[str]] = frozenset()

    def __init__(self, source_id: str, options: Mapping[str, Any] | None):
        self.source_id = source_id
        self.options = dict(options or {})
        self._validate()

    def _validate(self) -> None:
        missing = sorted(self.required - self.options.keys())
        if missing:
            raise ConfigError(
                f"[{self.source_id}] connecteur '{self.type}' : option(s) obligatoire(s) manquante(s) : "
                f"{', '.join(missing)}"
            )
        unknown = sorted(self.options.keys() - self.required - self.optional)
        if unknown:
            allowed = ", ".join(sorted(self.required | self.optional))
            raise ConfigError(
                f"[{self.source_id}] connecteur '{self.type}' : option(s) inconnue(s) : {', '.join(unknown)} "
                f"(options acceptées : {allowed})"
            )

    @abstractmethod
    def fetch(self, bronze: BronzeRun) -> list[StoredFile]:
        """Récupère les données et les écrit dans ``bronze``. Renvoie les fichiers écrits."""
