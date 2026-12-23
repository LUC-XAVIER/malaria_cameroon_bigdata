# Ingestion vers Bronze : framework de connecteurs

> Tickets **T09 · Créer framework local_file/http_file** (Leslie, S1) et **T10 · Créer connecteur REST et manifeste** (Leslie, S2).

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
| [src/malaria_ingest/connectors/rest_api.py](../src/malaria_ingest/connectors/rest_api.py) | API REST JSON : pagination, authentification (T10) |
| [src/malaria_ingest/http.py](../src/malaria_ingest/http.py) | Reprises avec délai croissant, tracées (T10) |
| [src/malaria_ingest/runner.py](../src/malaria_ingest/runner.py) | Exécution d'une source, vérification SHA-256, manifeste (T10) |
| [src/malaria_ingest/bronze.py](../src/malaria_ingest/bronze.py) | Rangement Bronze, écriture atomique, SHA-256, `verify_run` |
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
| `http_file` | `url` | `filename`, `params`, `timeout_seconds` (défaut : 60), `retries` |
| `rest_api` | `url` | `params`, `headers`, `items_key`, `pagination`, `auth`, `filename_prefix`, `max_pages` (défaut : 1000), `timeout_seconds`, `retries` |

Chaque source peut aussi déclarer `licence` et `citation`, recopiées dans le manifeste.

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

## Connecteur REST (T10)

### Pagination

| `pagination.type` | Fonctionnement | Exemple de source |
|---|---|---|
| `none` (défaut) | Une seule requête | — |
| `next_link` | Suit le lien de page suivante (`next_key`, défaut `@odata.nextLink`) | OMS (OData) |
| `page_number` | `page_param`=1, 2, 3… ; s'arrête à `total_pages_key` ou sur une page incomplète | API DHS (`TotalPages`) |
| `offset` | `offset_param`=0, n, 2n… ; s'arrête sur une page incomplète (`items_key` obligatoire) | APIs `limit`/`offset` |

Chaque page est écrite telle quelle : `<prefixe>_p0001.json`, `<prefixe>_p0002.json`… Le garde-fou `max_pages` provoque une erreur explicite plutôt qu'un jeu de données incomplet silencieux.

### Authentification

Les secrets ne sont **jamais** dans le YAML : seulement le **nom** de la variable d'environnement (définie dans `.env`).

```yaml
auth: { type: bearer, token_env: CDS_TOKEN }               # en-tête Authorization: Bearer …
auth: { type: basic, username_env: U, password_env: P }
auth: { type: header, name: X-API-Key, value_env: MA_CLE }
auth: { type: query, name: apiKey, value_env: MA_CLE }    # valeur masquée (***) dans le manifeste
```

Une variable absente provoque l'erreur : `[src] variable d'environnement 'X' absente ou vide`.

### Délais et reprises

```yaml
timeout_seconds: 60
retries: { max_retries: 4, backoff_seconds: 1, max_backoff_seconds: 60, status: [429, 500, 502, 503, 504] }
```

- Sont repris : les codes listés dans `status`, les délais dépassés et les erreurs réseau. Les autres erreurs (404, 401…) échouent tout de suite.
- L'attente double à chaque essai (1 s, 2 s, 4 s…). L'en-tête `Retry-After` du serveur est respecté.
- **Chaque tentative** est tracée dans le manifeste (`attempts`). L'échec définitif donne l'historique complet : `échec définitif après 3 tentative(s) … (historique : #1 HTTP 500 ; #2 HTTP 500 ; #3 HTTP 500)`.

## Manifeste de provenance (T10)

Chaque run écrit `data/bronze/<source_id>/<run_id>/manifest.json`, **en cas de succès comme d'échec** :

```json
{
  "manifest_version": 1,
  "source_id": "dhs_api_cmr_paludisme",
  "run_id": "demo-t10",
  "connector": "rest_api",
  "status": "success",
  "error": null,
  "started_at": "2026-12-10T22:36:16+00:00",
  "finished_at": "2026-12-10T22:36:18+00:00",
  "licence": "…",
  "citation": "…",
  "options": { "url": "…", "pagination": { … } },
  "sha256_verified": true,
  "totals": { "files": 2, "size_bytes": 123706, "records": 187, "http_attempts": 2, "http_retries": 0 },
  "files": [ { "name": "…_p0001.json", "size_bytes": 66492, "sha256": "…", "origin": "https://…",
               "retrieved_at": "…", "page": 1, "http_status": 200, "records": 100 } ],
  "attempts": [ { "at": "…", "attempt": 1, "url": "https://…", "status": 200, "outcome": "ok" } ]
}
```

### Empreintes SHA-256

1. Le SHA-256 est calculé **pendant** l'écriture.
2. À la fin du run, chaque fichier est **relu** et son empreinte recalculée. En cas d'écart, le run échoue (`sha256_verified: false`).
3. Vérification ultérieure (par exemple avant la couche Silver) :

```bash
python -m malaria_ingest --verify data/bronze/dhs_api_cmr_paludisme/demo-t10
# OK : toutes les empreintes … sont conformes   (code 0)
# KO : empreinte différente pour …              (code 1)
```

## Ajouter un connecteur

```python
from malaria_ingest.connectors import Connector, register

@register
class MonConnecteur(Connector):
    type = "mon_connecteur"          # nom utilisé dans le YAML
    required = frozenset({"url"})
    optional = frozenset({"timeout_seconds"})

    def fetch(self, bronze):
        self.keep(bronze.write_stream("fichier.json", morceaux_d_octets, origin=self.options["url"]))
        return self.files
```

`self.keep(...)` enregistre le fichier pour le manifeste, même si une erreur survient ensuite.

Puis l'importer dans `connectors/__init__.py`.

## Tests

```bash
python -m pytest
```

Les 48 tests couvrent le registre, le rangement dans Bronze, les trois connecteurs, les trois paginations, les reprises et l'échec final, l'authentification (et le masquage des secrets), le manifeste, la vérification des empreintes, la lecture du YAML et la ligne de commande. Les tests HTTP utilisent un serveur local et ne nécessitent pas Internet.

## Vérification réelle (2026-12-10)

`--all --run-id demo-t09` sur `config/sources.example.yaml` :
- OMS : `MALARIA_EST_CASES_CMR.json`, 16 163 octets ✅
- MAP : raster Cameroun 2022, 1 671 616 octets, SHA-256 identique au pilote du T06 ✅
- DHS : erreur explicite attendue (aucun fichier déposé dans `data/inbox/dhs/`) ✅

`--source who_malaria_est_cases --source dhs_api_cmr_paludisme --source map_pfpr_cmr_2022 --run-id demo-t10` :
- API DHS : **2 pages** récupérées par pagination `page_number`, 187 enregistrements ✅
- OMS : 1 page (l'API ne renvoie pas de lien suivant pour ce volume), même SHA-256 qu'au T09 ✅
- MAP : même SHA-256 que le pilote du T06 ✅
- `--verify` : OK pour les trois runs ✅

## Hors périmètre (tickets suivants)

- T02 : stockage S3 (SeaweedFS/MinIO). Bronze est local pour l'instant ; `BronzeRun` est le seul endroit à adapter.
- T04 : le manifeste pourra aussi être enregistré dans PostgreSQL (`ops`), lié au run.
- T12 : contrôles qualité sur les fichiers Bronze.
