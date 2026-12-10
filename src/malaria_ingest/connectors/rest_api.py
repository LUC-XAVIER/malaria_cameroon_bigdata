"""Connecteur ``rest_api`` : API REST JSON, paginée et éventuellement authentifiée (T10).

Chaque page est écrite telle quelle (en flux) dans Bronze :
``<prefixe>_p0001.json``, ``<prefixe>_p0002.json``…

Options YAML :
  url              (obligatoire) point d'accès de l'API
  params, headers  (facultatif)  dictionnaires
  items_key        (facultatif)  clé de la liste d'enregistrements (« value », « Data », « a.b »)
  pagination       (facultatif)  voir ci-dessous ; défaut : une seule page
  auth             (facultatif)  voir ci-dessous ; les secrets viennent de variables d'environnement
  filename_prefix  (facultatif)  défaut : source_id
  max_pages        (facultatif)  garde-fou, défaut : 1000 (dépassement = erreur explicite)
  timeout_seconds  (facultatif)  défaut : 60
  retries          (facultatif)  {max_retries, backoff_seconds, max_backoff_seconds, status}

Pagination :
  {type: none}
  {type: next_link, next_key: "@odata.nextLink"}            lien vers la page suivante dans la réponse
  {type: page_number, page_param: page, size_param: perpage, size: 100, start: 1,
   total_pages_key: TotalPages}                              numéro de page
  {type: offset, offset_param: $skip, limit_param: $top, limit: 1000, start: 0}

Authentification (jamais de secret dans le YAML) :
  {type: bearer, token_env: MON_TOKEN}
  {type: basic, username_env: U, password_env: P}
  {type: header, name: X-API-Key, value_env: MA_CLE}
  {type: query, name: apiKey, value_env: MA_CLE}           valeur masquée dans le manifeste
"""

from __future__ import annotations

import json
import os
from dataclasses import replace
from typing import Any
from urllib.parse import urljoin, urlparse

import requests

from ..bronze import BronzeRun, StoredFile
from ..errors import ConfigError, DownloadError
from ..http import RetryPolicy, get_with_retries
from .base import Connector
from .registry import register

_CHUNK = 1024 * 1024

_PAGINATION_KEYS = {
    "none": set(),
    "next_link": {"next_key"},
    "page_number": {"page_param", "size_param", "size", "start", "total_pages_key"},
    "offset": {"offset_param", "limit_param", "limit", "start"},
}
_AUTH_KEYS = {
    "bearer": {"token_env"},
    "basic": {"username_env", "password_env"},
    "header": {"name", "value_env"},
    "query": {"name", "value_env"},
}


def _dig(body: Any, dotted: str | None) -> Any:
    if not dotted:
        return None
    if isinstance(body, dict) and dotted in body:  # clé contenant un point, ex. « @odata.nextLink »
        return body[dotted]
    for key in dotted.split("."):
        if not isinstance(body, dict) or key not in body:
            return None
        body = body[key]
    return body


@register
class RestApiConnector(Connector):
    type = "rest_api"
    required = frozenset({"url"})
    optional = frozenset({"params", "headers", "items_key", "pagination", "auth", "filename_prefix",
                          "max_pages", "timeout_seconds", "retries"})

    # ------------------------------------------------------------------ validation
    def _validate(self) -> None:
        super()._validate()
        sid = self.source_id
        if urlparse(str(self.options["url"])).scheme not in ("http", "https"):
            raise ConfigError(f"[{sid}] url doit commencer par http:// ou https://")
        for key in ("params", "headers"):
            if key in self.options and not isinstance(self.options[key], dict):
                raise ConfigError(f"[{sid}] '{key}' doit être un dictionnaire")
        self.policy = RetryPolicy.from_options(sid, self.options.get("retries"))

        pag = dict(self.options.get("pagination") or {"type": "none"})
        ptype = pag.pop("type", None)
        if ptype not in _PAGINATION_KEYS:
            raise ConfigError(f"[{sid}] pagination.type doit être parmi {sorted(_PAGINATION_KEYS)} (reçu : {ptype!r})")
        unknown = set(pag) - _PAGINATION_KEYS[ptype]
        if unknown:
            raise ConfigError(f"[{sid}] pagination '{ptype}' : option(s) inconnue(s) {sorted(unknown)}")
        if ptype == "offset" and not self.options.get("items_key"):
            raise ConfigError(f"[{sid}] pagination 'offset' : 'items_key' est obligatoire pour savoir quand s'arrêter")
        if ptype == "page_number" and not (pag.get("total_pages_key") or self.options.get("items_key")):
            raise ConfigError(f"[{sid}] pagination 'page_number' : indiquer 'total_pages_key' ou 'items_key'")
        self.pagination = {"type": ptype, **pag}

        auth = self.options.get("auth")
        if auth is not None:
            auth = dict(auth)
            atype = auth.pop("type", None)
            if atype not in _AUTH_KEYS:
                raise ConfigError(f"[{sid}] auth.type doit être parmi {sorted(_AUTH_KEYS)} (reçu : {atype!r})")
            if set(auth) != _AUTH_KEYS[atype]:
                raise ConfigError(f"[{sid}] auth '{atype}' : options attendues {sorted(_AUTH_KEYS[atype])}, "
                                  f"reçues {sorted(auth)}")
            self.auth = {"type": atype, **auth}
        else:
            self.auth = None

    def _env(self, name: str) -> str:
        value = os.environ.get(name)
        if not value:
            raise ConfigError(f"[{self.source_id}] variable d'environnement '{name}' absente ou vide "
                              "(à définir dans .env, jamais dans le YAML)")
        return value

    def _apply_auth(self, session: requests.Session, params: dict[str, Any]) -> set[str]:
        """Configure l'authentification ; renvoie les paramètres d'URL à masquer."""
        if not self.auth:
            return set()
        a = self.auth
        if a["type"] == "bearer":
            session.headers["Authorization"] = f"Bearer {self._env(a['token_env'])}"
        elif a["type"] == "basic":
            session.auth = (self._env(a["username_env"]), self._env(a["password_env"]))
        elif a["type"] == "header":
            session.headers[a["name"]] = self._env(a["value_env"])
        elif a["type"] == "query":
            params[a["name"]] = self._env(a["value_env"])
            return {a["name"]}
        return set()

    # ------------------------------------------------------------------ récupération
    def fetch(self, bronze: BronzeRun) -> list[StoredFile]:
        opts, pag = self.options, self.pagination
        timeout = float(opts.get("timeout_seconds", 60))
        max_pages = int(opts.get("max_pages", 1000))
        prefix = opts.get("filename_prefix", self.source_id)
        params: dict[str, Any] = dict(opts.get("params") or {})
        url: str | None = opts["url"]

        with requests.Session() as session:
            session.headers.update(opts.get("headers") or {})
            secret = self._apply_auth(session, params)

            ptype = pag["type"]
            number = int(pag.get("start", 1 if ptype == "page_number" else 0))
            page = 0
            while url is not None:
                page += 1
                if page > max_pages:
                    raise DownloadError(f"[{self.source_id}] max_pages={max_pages} atteint : données incomplètes "
                                        "(augmenter max_pages ou vérifier la pagination)")
                if ptype == "page_number":
                    params[pag.get("page_param", "page")] = number
                    if pag.get("size_param"):
                        params[pag["size_param"]] = pag.get("size", 100)
                elif ptype == "offset":
                    params[pag.get("offset_param", "offset")] = number
                    params[pag.get("limit_param", "limit")] = pag.get("limit", 100)

                body, stored = self._fetch_page(session, bronze, url, params, timeout, secret, prefix, page)
                items = _dig(body, opts.get("items_key"))
                n_items = len(items) if isinstance(items, list) else None
                self.keep(replace(stored, extra={**stored.extra, "records": n_items}))

                # page suivante ?
                if ptype == "none":
                    url = None
                elif ptype == "next_link":
                    nxt = _dig(body, pag.get("next_key", "@odata.nextLink"))
                    url = urljoin(url, nxt) if nxt else None
                    params = {}  # le lien suivant contient déjà ses paramètres
                    if secret:  # l'authentification par paramètre doit être rajoutée
                        self._apply_auth(session, params)
                elif ptype == "page_number":
                    total = _dig(body, pag.get("total_pages_key"))
                    size = pag.get("size") if pag.get("size_param") else None
                    if total is not None:
                        done = number >= int(total)
                    else:
                        done = not n_items or (size is not None and n_items < int(size))
                    number += 1
                    url = None if done else url
                elif ptype == "offset":
                    done = not n_items or n_items < int(pag.get("limit", 100))
                    number += n_items or 0
                    url = None if done else url
        return self.files

    def _fetch_page(self, session, bronze, url, params, timeout, secret, prefix, page):
        resp = get_with_retries(session, url, source_id=self.source_id, policy=self.policy, trace=self.trace,
                                timeout=timeout, params=params or None, secret_params=secret)
        with resp:
            try:
                stored = bronze.write_stream(
                    f"{prefix}_p{page:04d}.json", resp.iter_content(_CHUNK),
                    origin=self.trace[-1]["url"],  # URL déjà masquée
                    extra={"page": page, "http_status": resp.status_code,
                           "content_type": resp.headers.get("Content-Type")})
            except requests.RequestException as exc:
                raise DownloadError(f"[{self.source_id}] coupure pendant la page {page} : {exc}") from exc
        try:
            body = json.loads(stored.path.read_bytes())
        except ValueError as exc:
            self.keep(stored)
            raise DownloadError(f"[{self.source_id}] page {page} : réponse non JSON ({exc})") from exc
        return body, stored
