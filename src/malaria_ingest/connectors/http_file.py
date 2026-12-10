"""Connecteur ``http_file`` : télécharge un fichier par HTTP(S) dans Bronze.

Le contenu est écrit en flux (streaming), sans être chargé entièrement en mémoire.
Pour une API paginée ou authentifiée, utiliser ``rest_api`` (T10).

Options YAML :
  url              (obligatoire) adresse du fichier
  filename         (facultatif)  nom dans Bronze ; par défaut, dernier segment de l'URL
  params           (facultatif)  paramètres de requête (dictionnaire)
  timeout_seconds  (facultatif)  délai maximal de connexion et de lecture (défaut : 60)
  retries          (facultatif)  {max_retries, backoff_seconds, max_backoff_seconds, status}
"""

from __future__ import annotations

from pathlib import PurePosixPath
from urllib.parse import unquote, urlparse

import requests

from ..bronze import BronzeRun, StoredFile
from ..errors import ConfigError, DownloadError
from ..http import RetryPolicy, get_with_retries
from .base import Connector
from .registry import register

_CHUNK = 1024 * 1024


@register
class HttpFileConnector(Connector):
    type = "http_file"
    required = frozenset({"url"})
    optional = frozenset({"filename", "params", "timeout_seconds", "retries"})

    def _validate(self) -> None:
        super()._validate()
        scheme = urlparse(str(self.options["url"])).scheme
        if scheme not in ("http", "https"):
            raise ConfigError(f"[{self.source_id}] url doit commencer par http:// ou https:// (reçu : '{scheme}')")
        if "params" in self.options and not isinstance(self.options["params"], dict):
            raise ConfigError(f"[{self.source_id}] 'params' doit être un dictionnaire clé: valeur")
        self.policy = RetryPolicy.from_options(self.source_id, self.options.get("retries"))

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
        timeout = float(self.options.get("timeout_seconds", 60))
        filename = self._filename()
        with requests.Session() as session:
            resp = get_with_retries(session, self.options["url"], source_id=self.source_id, policy=self.policy,
                                    trace=self.trace, timeout=timeout, params=self.options.get("params"))
            with resp:
                try:
                    self.keep(bronze.write_stream(
                        filename, resp.iter_content(_CHUNK), origin=resp.url,
                        extra={"http_status": resp.status_code, "content_type": resp.headers.get("Content-Type")}))
                except requests.RequestException as exc:
                    raise DownloadError(f"[{self.source_id}] coupure pendant le téléchargement de {resp.url} : {exc}") from exc
        return self.files
