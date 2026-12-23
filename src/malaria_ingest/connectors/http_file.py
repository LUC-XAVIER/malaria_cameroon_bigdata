"""Connecteur ``http_file`` : télécharge un fichier par HTTP(S) dans Bronze.

Le contenu est écrit en flux (streaming), sans être chargé entièrement en mémoire.
Les reprises automatiques, la pagination et l'authentification relèvent du
connecteur REST (T10).

Options YAML :
  url              (obligatoire) adresse du fichier
  filename         (facultatif)  nom dans Bronze ; par défaut, dernier segment de l'URL
  params           (facultatif)  paramètres de requête (dictionnaire)
  timeout_seconds  (facultatif)  délai maximal de connexion et de lecture (défaut : 60)
"""

from __future__ import annotations

from pathlib import PurePosixPath
from urllib.parse import unquote, urlparse

import requests

from ..bronze import BronzeRun, StoredFile
from ..errors import ConfigError, DownloadError
from .base import Connector
from .registry import register

_CHUNK = 1024 * 1024


@register
class HttpFileConnector(Connector):
    type = "http_file"
    required = frozenset({"url"})
    optional = frozenset({"filename", "params", "timeout_seconds"})

    def _validate(self) -> None:
        super()._validate()
        scheme = urlparse(str(self.options["url"])).scheme
        if scheme not in ("http", "https"):
            raise ConfigError(f"[{self.source_id}] url doit commencer par http:// ou https:// (reçu : '{scheme}')")
        if "params" in self.options and not isinstance(self.options["params"], dict):
            raise ConfigError(f"[{self.source_id}] 'params' doit être un dictionnaire clé: valeur")

    def _filename(self) -> str:
        if "filename" in self.options:
            return str(self.options["filename"])
        name = unquote(PurePosixPath(urlparse(self.options["url"]).path).name)
        if not name:
            raise ConfigError(
                f"[{self.source_id}] impossible de déduire un nom de fichier depuis l'URL ; ajoutez l'option 'filename'"
            )
        return name

    def fetch(self, bronze: BronzeRun) -> list[StoredFile]:
        url = self.options["url"]
        timeout = float(self.options.get("timeout_seconds", 60))
        filename = self._filename()
        try:
            with requests.get(url, params=self.options.get("params"), stream=True, timeout=timeout) as resp:
                if resp.status_code >= 400:
                    raise DownloadError(
                        f"[{self.source_id}] HTTP {resp.status_code} {resp.reason} pour {resp.url}"
                    )
                return [bronze.write_stream(filename, resp.iter_content(_CHUNK), origin=resp.url)]
        except requests.Timeout as exc:
            raise DownloadError(f"[{self.source_id}] délai dépassé ({timeout:g} s) pour {url}") from exc
        except requests.RequestException as exc:
            raise DownloadError(f"[{self.source_id}] erreur réseau pour {url} : {exc}") from exc
