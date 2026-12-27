# Harmonisation pays ↔ ISO3 et cas ambigus (T07)

Référentiel : [country_iso3.csv](country_iso3.csv) (50 entrées issues de la région OMS `AFR`, croisées avec l'extrait local WDI de la Banque mondiale).

## Règles d'harmonisation

1. **Clé de jointure unique : `iso3` (3 lettres majuscules, ISO 3166-1 alpha-3)** — ne jamais joindre deux sources par le libellé texte du pays.
2. **Filtrage des agrégats WDI :** le fichier WDI contient 266 codes de 3 lettres, incluant des agrégats régionaux/économiques (`AFE`, `AFW`, `ARB`, `SSF`, `WLD`, etc.) qui respectent pourtant le motif `^[A-Z]{3}$`. Toute ingestion WDI doit faire une jointure interne sur `mappings/country_iso3.csv` (avec `is_sovereign_state = true` pour les comparaisons nationales).
3. **Normalisation textuelle (si une source ne fournit que le nom) :** minuscules, suppression des accents/ponctuations, recherche dans `who_name`, `wdi_name` et la colonne `aliases` (séparée par `|`).

## Cas ambigus et divergences identifiés

| ISO3 | Libellé OMS (`GHO`) | Libellé WDI | Type d'ambiguïté / Règle |
|---|---|---|---|
| `COG` | Congo | Congo, Rep. | **Homonymie fréquente** avec `COD`. Ne jamais faire de correspondance floue sur « Congo ». |
| `COD` | Democratic Republic of the Congo | Congo, Dem. Rep. | Variantes fréquentes : *DRC*, *DR Congo*, *Congo-Kinshasa*, *Zaïre*. |
| `GMB` | Gambia | Gambia, The | Article défini en suffixe dans WDI. |
| `TZA` | United Republic of Tanzania | Tanzania | Nom officiel long côté OMS vs nom court côté WDI. |
| `CIV` | Côte d'Ivoire | Côte d'Ivoire | Risque d'encodage UTF-8 / accents (`Cote d'Ivoire`, `Ivory Coast`). |
| `CPV` | Cabo Verde | Cabo Verde | Ancien libellé *Cape Verde* encore présent dans certains jeux historiques. |
| `SWZ` | Eswatini | Eswatini | Ancien libellé *Swaziland* dans les séries antérieures à 2018. |
| `STP` | Sao Tome and Principe | Sao Tome and Principe | Variantes accentuées (`São Tomé and Príncipe`). |
| `MYT`, `REU`, `SHN` | Mayotte, Reunion, St Helena… | *(absent)* | Territoires non souverains présents dans OMS `AFR`, absents de WDI (`is_sovereign_state = false`). À exclure par défaut du panel comparatif national. |
