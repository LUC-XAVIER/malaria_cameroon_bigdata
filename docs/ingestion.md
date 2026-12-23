# Ingestion vers Bronze : framework de connecteurs

> Ticket **T09 · Créer framework local_file/http_file** (Leslie, S1). Le connecteur REST et le manifeste suivront en T10.

## Principe

1. Le fichier YAML déclare les sources. Chaque source choisit un **connecteur** par son nom.
2. Le **registre** retrouve la classe du connecteur à partir de ce nom.
3. Le connecteur récupère les données et les écrit dans **Bronze**, dans `<bronze_root>/<source_id>/<run_id>/<fichier>`.

```
config/sources.yaml ──► registre ──► local_file / http_file ──► data/bronze/<source>/<run_id>/<fichier>
```

## Code

| Fichier | Rôle |
|---|---|
| [src/malaria_ingest/connectors/base.py](../src/malaria_ingest/connectors/base.py) | Interface `Connector`, validation des options |
| [src/malaria_ingest/connectors/registry.py](../src/malaria_ingest/connectors/registry.py) | Registre (`@register`, `create`) |
| [src/malaria_ingest/connectors/local_file.py](../src/malaria_ingest/connectors/local_file.py) | Copie de fichiers locaux (jokers acceptés) |
| [src/malaria_ingest/connectors/http_file.py](../src/malaria_ingest/connectors/http_file.py) | Téléchargement HTTP(S) en flux |
| [src/malaria_ingest/bronze.py](../src/malaria_ingest/bronze.py) | Rangement Bronze, écriture atomique, SHA-256 |
| [src/malaria_ingest/config.py](../src/malaria_ingest/config.py) | Lecture et validation du YAML |
| [src/malaria_ingest/errors.py](../src/malaria_ingest/errors.py) | Erreurs explicites |

## Configuration

Voir [config/sources.example.yaml](../config/sources.example.yaml).

```yaml
bronze_root: data/bronze
sources:
  who_malaria_est_cases:
    connector: http_file          # choix du connecteur
    options:
      url: https://ghoapi.azureedge.net/api/MALARIA_EST_CASES
      params: { $filter: "SpatialDim eq 'CMR'" }
      filename: MALARIA_EST_CASES_CMR.json
```

| Connecteur | Options obligatoires | Options facultatives |
|---|---|---|
| `local_file` | `path` (jokers `*` acceptés) | `filename` |
| `http_file` | `url` | `filename`, `params`, `timeout_seconds` (défaut : 60) |

## Utilisation

```bash
pip install -e ".[test]"
python -m malaria_ingest --config config/sources.example.yaml --source who_malaria_est_cases
python -m malaria_ingest --config config/sources.example.yaml --all --run-id 20261210T120000Z
```

- Une ligne JSON est affichée par fichier écrit : chemin, taille, SHA-256 et origine.
- Le `run_id` est fourni par Airflow (T04, T15). À défaut, il est généré à partir de l'horodatage UTC.
- Code de sortie : `0` si tout réussit, `1` si au moins une source a échoué, `2` si la configuration est invalide.

## Garanties

- **Écriture atomique** : un fichier visible dans Bronze est toujours complet. En cas d'erreur, aucun fichier partiel ne reste.
- **Relance du même run** : le fichier est remplacé, ce qui permet les reprises Airflow.
- **Sécurité** : `source_id`, `run_id` et les noms de fichiers sont validés, ce qui empêche d'écrire en dehors de Bronze (`../`).
- **Erreurs explicites**, toujours préfixées par la source :

| Erreur | Exemple de message |
|---|---|
| `ConfigError` | `[who] connecteur inconnu : 'ftp_file'. Connecteurs disponibles : http_file, local_file` |
| `SourceNotFoundError` | `[dhs_cm2022mis] aucun fichier trouvé pour path='data/inbox/dhs/CM*2022*.zip'` |
| `DownloadError` | `[who] HTTP 404 Not Found pour https://…` |
| `BronzeWriteError` | `run_id invalide : '../x'…` |

## Ajouter un connecteur

```python
from malaria_ingest.connectors import Connector, register

@register
class MonConnecteur(Connector):
    type = "mon_connecteur"          # nom utilisé dans le YAML
    required = frozenset({"url"})
    optional = frozenset({"timeout_seconds"})

    def fetch(self, bronze):
        return [bronze.write_stream("fichier.json", morceaux_d_octets, origin=self.options["url"])]
```

Puis l'importer dans `connectors/__init__.py`.

## Tests

```bash
python -m pytest
```

Les 26 tests couvrent le registre, le rangement dans Bronze, les deux connecteurs, la lecture du YAML et la ligne de commande. Les tests HTTP utilisent un serveur local et ne nécessitent pas Internet.

## Vérification réelle (2026-12-10)

`--all --run-id demo-t09` sur `config/sources.example.yaml` :
- OMS : `MALARIA_EST_CASES_CMR.json`, 16 163 octets ✅
- MAP : raster Cameroun 2022, 1 671 616 octets, SHA-256 identique au pilote du T06 ✅
- DHS : erreur explicite attendue (aucun fichier déposé dans `data/inbox/dhs/`) ✅

## Hors périmètre (tickets suivants)

- T10 : connecteur REST (pagination, authentification, reprises) et manifeste JSON de provenance.
- T02 : stockage S3 (SeaweedFS/MinIO). Bronze est local pour l'instant ; `BronzeRun` est le seul endroit à adapter.
