# Notebooks d'exploration

| Notebook | Ticket | Contenu |
|---|---|---|
| [t06_01_who_gho_profilage.ipynb](t06_01_who_gho_profilage.ipynb) | T06 | Profilage des indicateurs paludisme de l'OMS pour le Cameroun |
| [t06_02_map_catalogue_pilote.ipynb](t06_02_map_catalogue_pilote.ipynb) | T06 | Catalogue des rasters Malaria Atlas et extraction pilote |

Le compte rendu se trouve dans [docs/exploration/t06-who-map.md](../docs/exploration/t06-who-map.md).

## Relancer

Prérequis : Python 3.10 ou plus récent, avec `pandas`, `numpy`, `requests`, `matplotlib` et `jupyter`.

```bash
pip install pandas numpy requests matplotlib jupyter
cd notebooks
jupyter notebook
```

Les notebooks doivent être lancés **depuis le dossier `notebooks/`**, car ils écrivent dans `../docs/exploration/` et `../data/`.
Les données téléchargées vont dans `data/`, qui est ignoré par Git.
