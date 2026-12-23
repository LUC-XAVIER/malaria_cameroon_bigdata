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
import os
import re
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import BinaryIO, Iterable

from .errors import BronzeWriteError

# Identifiants autorisés : lettres, chiffres, « . », « _ », « - » et « = ».
# Cela empêche toute sortie du dossier Bronze (« ../ », chemins absolus).
_SAFE_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._=-]{0,127}$")
_CHUNK = 1024 * 1024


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
    origin: str  # chemin local ou URL d'origine


class BronzeRun:
    """Dossier Bronze d'une source pour un run donné."""

    def __init__(self, root: str | os.PathLike, source_id: str, run_id: str):
        self.root = Path(root)
        self.source_id = check_id(source_id, "source_id")
        self.run_id = check_id(run_id, "run_id")

    @property
    def directory(self) -> Path:
        return self.root / self.source_id / self.run_id

    def write_stream(self, filename: str, chunks: Iterable[bytes], origin: str) -> StoredFile:
        """Écrit un flux d'octets dans Bronze, sans le charger entièrement en mémoire."""
        check_id(filename, "Nom de fichier")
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
        return StoredFile(self.source_id, self.run_id, target, size, digest.hexdigest(), origin)

    def write_file(self, filename: str, fileobj: BinaryIO, origin: str) -> StoredFile:
        return self.write_stream(filename, iter(lambda: fileobj.read(_CHUNK), b""), origin)
