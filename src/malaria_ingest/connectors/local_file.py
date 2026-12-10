"""Connecteur ``local_file`` : copie un ou plusieurs fichiers locaux dans Bronze.

Usage typique : fichiers déposés à la main (DHS/MIS téléchargés depuis le site,
exports ponctuels).

Options YAML :
  path      (obligatoire) chemin du fichier ; les jokers glob (* ? [..]) sont acceptés
  filename  (facultatif)  nom dans Bronze ; seulement si ``path`` désigne un seul fichier
"""

from __future__ import annotations

import glob
from pathlib import Path

from ..bronze import BronzeRun, StoredFile
from ..errors import ConfigError, SourceNotFoundError
from .base import Connector
from .registry import register


@register
class LocalFileConnector(Connector):
    type = "local_file"
    required = frozenset({"path"})
    optional = frozenset({"filename"})

    def _files(self) -> list[Path]:
        pattern = str(self.options["path"])
        matches = sorted(Path(p) for p in glob.glob(pattern) if Path(p).is_file())
        if not matches:
            raise SourceNotFoundError(f"[{self.source_id}] aucun fichier trouvé pour path='{pattern}'")
        if "filename" in self.options and len(matches) > 1:
            raise ConfigError(
                f"[{self.source_id}] 'filename' n'est possible que pour un seul fichier, "
                f"or path='{pattern}' en désigne {len(matches)}"
            )
        return matches

    def fetch(self, bronze: BronzeRun) -> list[StoredFile]:
        stored = []
        for src in self._files():
            name = self.options.get("filename", src.name)
            with open(src, "rb") as f:
                stored.append(bronze.write_file(name, f, origin=str(src.resolve())))
        return stored
