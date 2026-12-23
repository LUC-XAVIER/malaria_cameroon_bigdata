"""Requêtes HTTP avec reprises tracées, partagées par http_file et rest_api.

Chaque tentative (réussie ou non) est ajoutée à ``trace`` ; la trace est ensuite
recopiée dans le manifeste. En cas d'échec définitif, l'erreur liste toutes
les tentatives.
"""

from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Any, Mapping
from urllib.parse import parse_qsl, urlencode, urlparse, urlunparse

import requests

from .bronze import utc_now
from .errors import ConfigError, DownloadError

RETRY_STATUS = (429, 500, 502, 503, 504)
_sleep = time.sleep  # remplaçable dans les tests


@dataclass(frozen=True)
class RetryPolicy:
    max_retries: int = 4           # nombre de reprises après le premier essai
    backoff_seconds: float = 1.0   # attente : backoff × 2^(tentative-1), plafonnée
    max_backoff_seconds: float = 60.0
    status: tuple[int, ...] = RETRY_STATUS

    @classmethod
    def from_options(cls, source_id: str, opts: Mapping[str, Any] | None) -> "RetryPolicy":
        opts = dict(opts or {})
        unknown = set(opts) - {"max_retries", "backoff_seconds", "max_backoff_seconds", "status"}
        if unknown:
            raise ConfigError(f"[{source_id}] retries : option(s) inconnue(s) {sorted(unknown)}")
        try:
            return cls(
                max_retries=int(opts.get("max_retries", cls.max_retries)),
                backoff_seconds=float(opts.get("backoff_seconds", cls.backoff_seconds)),
                max_backoff_seconds=float(opts.get("max_backoff_seconds", cls.max_backoff_seconds)),
                status=tuple(int(s) for s in opts.get("status", RETRY_STATUS)),
            )
        except (TypeError, ValueError) as exc:
            raise ConfigError(f"[{source_id}] retries : valeur invalide ({exc})") from None

    def wait(self, attempt: int, resp: requests.Response | None) -> float:
        if resp is not None:
            retry_after = resp.headers.get("Retry-After", "")
            if retry_after.isdigit():
                return min(float(retry_after), self.max_backoff_seconds)
        return min(self.backoff_seconds * 2 ** (attempt - 1), self.max_backoff_seconds)


def redact_url(url: str, secret_params: set[str]) -> str:
    """Masque la valeur des paramètres secrets dans une URL (pour journaux et manifeste)."""
    if not secret_params:
        return url
    parts = urlparse(url)
    query = [(k, "***" if k in secret_params else v) for k, v in parse_qsl(parts.query, keep_blank_values=True)]
    return urlunparse(parts._replace(query=urlencode(query)))


def get_with_retries(
    session: requests.Session,
    url: str,
    *,
    source_id: str,
    policy: RetryPolicy,
    trace: list[dict[str, Any]],
    timeout: float,
    params: Any = None,
    headers: Mapping[str, str] | None = None,
    secret_params: set[str] = frozenset(),
) -> requests.Response:
    """GET en flux avec reprises. Renvoie une réponse 2xx/3xx ouverte (à fermer par l'appelant)."""
    attempts = policy.max_retries + 1
    history: list[str] = []
    for attempt in range(1, attempts + 1):
        entry: dict[str, Any] = {"at": utc_now(), "attempt": attempt, "url": redact_url(url, secret_params)}
        resp = None
        try:
            resp = session.get(url, params=params, headers=headers, stream=True, timeout=timeout)
            entry.update(url=redact_url(resp.url, secret_params), status=resp.status_code)
            if resp.status_code < 400:
                entry["outcome"] = "ok"
                trace.append(entry)
                return resp
            retryable = resp.status_code in policy.status
            entry["error"] = f"HTTP {resp.status_code} {resp.reason}"
        except requests.Timeout:
            retryable, entry["error"] = True, f"délai dépassé ({timeout:g} s)"
        except requests.ConnectionError as exc:
            retryable, entry["error"] = True, f"erreur réseau : {type(exc).__name__}"
        except requests.RequestException as exc:
            retryable, entry["error"] = False, f"{type(exc).__name__} : {exc}"

        history.append(f"#{attempt} {entry['error']}")
        if retryable and attempt < attempts:
            entry["outcome"] = "retry"
            entry["wait_seconds"] = policy.wait(attempt, resp)
            trace.append(entry)
            if resp is not None:
                resp.close()
            _sleep(entry["wait_seconds"])
            continue

        entry["outcome"] = "failed"
        trace.append(entry)
        if resp is not None:
            resp.close()
        raise DownloadError(
            f"[{source_id}] échec définitif après {attempt} tentative(s) pour {entry['url']} : {entry['error']}"
            f" (historique : {' ; '.join(history)})"
        )
    raise AssertionError("inaccessible")
