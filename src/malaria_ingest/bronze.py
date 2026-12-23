"""Écriture des fichiers bruts dans la couche Bronze.

Organisation : ``<bronze_root>/<source_id>/<run_id>/<nom_du_fichier>``

L'écriture est atomique : le fichier est d'abord écrit sous un nom temporaire,
puis renommé. Un fichier visible dans Bronze est donc toujours complet.
L'empreinte SHA-256 et la taille sont calculées pendant l'écriture.

Le stockage est local pour l'instant ; le passage à S3 (SeaweedFS/MinIO)
dépend de la plateforme (T02).
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, BinaryIO, Iterable

from .errors import BronzeWriteError

# Identifiants autorisés : lettres, chiffres, « . », « _ », « - » et « = ».
# Cela empêche toute sortie du dossier Bronze (« ../ », chemins absolus).
_SAFE_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._=-]{0,127}$")
_CHUNK = 1024 * 1024
MANIFEST_NAME = "manifest.json"  # nom réservé : un connecteur ne peut pas l'utiliser


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def sha256_of(path: Path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(_CHUNK), b""):
            digest.update(chunk)
    return digest.hexdigest()


def new_run_id() -> str:
    """Identifiant de run par défaut : horodatage UTC et suffixe aléatoire court."""
    return datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:6]


def check_id(value: str, kind: str) -> str:
    if not isinstance(value, str) or not _SAFE_ID.match(value) or ".." in value:
        raise BronzeWriteError(
            f"{kind} invalide : {value!r}. Caractères autorisés : lettres, chiffres, '.', '_', '-', '=' "
            "(128 maximum, sans '..')."
        )
    return value


@dataclass(frozen=True)
class StoredFile:
    """Fichier écrit dans Bronze."""

    source_id: str
    run_id: str
    path: Path
    size_bytes: int
    sha256: str
    origin: str  # chemin local ou URL d'origine (secrets masqués)
    retrieved_at: str = field(default_factory=utc_now)
    extra: dict[str, Any] = field(default_factory=dict)  # page, statut HTTP, nombre d'enregistrements…


class BronzeRun:
    """Dossier Bronze d'une source pour un run donné."""

    def __init__(self, root: str | os.PathLike, source_id: str, run_id: str):
        self.root = Path(root)
        self.source_id = check_id(source_id, "source_id")
        self.run_id = check_id(run_id, "run_id")

    @property
    def directory(self) -> Path:
        return self.root / self.source_id / self.run_id

    def write_stream(self, filename: str, chunks: Iterable[bytes], origin: str,
                     extra: dict[str, Any] | None = None) -> StoredFile:
        """Écrit un flux d'octets dans Bronze, sans le charger entièrement en mémoire."""
        check_id(filename, "Nom de fichier")
        if filename == MANIFEST_NAME:
            raise BronzeWriteError(f"[{self.source_id}] '{MANIFEST_NAME}' est un nom réservé au manifeste")
        return self._write(filename, chunks, origin, extra or {})

    def write_manifest(self, manifest: dict[str, Any]) -> Path:
        data = json.dumps(manifest, indent=2, ensure_ascii=False).encode("utf-8")
        return self._write(MANIFEST_NAME, [data], origin="manifest", extra={}).path

    def _write(self, filename: str, chunks: Iterable[bytes], origin: str, extra: dict[str, Any]) -> StoredFile:
        target = self.directory / filename
        tmp = target.with_name(f".{filename}.{uuid.uuid4().hex}.part")
        digest, size = hashlib.sha256(), 0
        try:
            self.directory.mkdir(parents=True, exist_ok=True)
            with open(tmp, "wb") as out:
                for chunk in chunks:
                    if chunk:
                        out.write(chunk)
                        digest.update(chunk)
                        size += len(chunk)
            os.replace(tmp, target)  # atomique ; remplace le fichier d'un essai précédent du même run
        except BaseException as exc:
            # Quelle que soit l'erreur (disque, réseau pendant le flux…), aucun fichier partiel ne reste.
            tmp.unlink(missing_ok=True)
            if isinstance(exc, OSError):
                raise BronzeWriteError(
                    f"[{self.source_id}] écriture impossible de {target} : {exc}"
                ) from exc
            raise
        return StoredFile(self.source_id, self.run_id, target, size, digest.hexdigest(), origin, extra=extra)

    def write_file(self, filename: str, fileobj: BinaryIO, origin: str) -> StoredFile:
        return self.write_stream(filename, iter(lambda: fileobj.read(_CHUNK), b""), origin)


def verify_run(run_dir: str | os.PathLike) -> list[str]:
    """Recalcule le SHA-256 de chaque fichier listé dans le manifeste d'un run.

    Renvoie la liste des problèmes (vide si tout est conforme).
    """
    run_dir = Path(run_dir)
    manifest_path = run_dir / MANIFEST_NAME
    if not manifest_path.is_file():
        return [f"manifeste absent : {manifest_path}"]
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    problems = []
    for f in manifest.get("files", []):
        path = run_dir / f["name"]
        if not path.is_file():
            problems.append(f"fichier absent : {f['name']}")
        elif (actual := sha256_of(path)) != f["sha256"]:
            problems.append(f"empreinte différente pour {f['name']} : attendu {f['sha256']}, trouvé {actual}")
    return problems
