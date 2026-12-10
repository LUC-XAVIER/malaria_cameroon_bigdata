"""Erreurs explicites de l'ingestion.

Chaque message indique la source concernée et la cause, pour être lisible
directement dans les journaux Airflow.
"""


class IngestionError(Exception):
    """Classe mère de toutes les erreurs d'ingestion."""


class ConfigError(IngestionError):
    """Configuration YAML invalide (clé manquante, connecteur inconnu…)."""


class SourceNotFoundError(IngestionError):
    """Le fichier ou la ressource à ingérer n'existe pas."""


class DownloadError(IngestionError):
    """Échec d'un téléchargement (code HTTP, réseau, délai dépassé)."""


class BronzeWriteError(IngestionError):
    """Échec de l'écriture dans la couche Bronze."""
