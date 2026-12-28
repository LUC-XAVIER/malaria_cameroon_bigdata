# Harmonisation pays ↔ ISO3 et cas ambigus (T07)

Référentiel : [country_iso3.csv](country_iso3.csv) (50 entrées issues de la région OMS `AFR`, croisées avec l'extrait local WDI de la Banque mondiale).

## Règles d'harmonisation

1. **Clé de jointure unique : `iso3` (3 lettres majuscules, ISO 3166-1 alpha-3)** — ne jamais joindre deux sources par le libellé texte du pays.
2. **Filtrage des agrégats WDI :** le fichier WDI contient 266 codes de 3 lettres, incluant des agrégats régionaux/économiques (`AFE`, `AFW`, `ARB`, `SSF`, `WLD`, etc.) qui respectent pourtant le motif `^[A-Z]{3}$`. Toute ingestion WDI doit faire une jointure interne sur `mappings/country_iso3.csv` (avec `is_sovereign_state = true` pour les comparaisons nationales).
3. **Normalisation textuelle (si une source ne fournit que le nom) :** minuscules, normalisation des apostrophes typographiques (`’` `U+2019` → `'`), suppression des notes de bas de page numériques en suffixe (ex. `Congo1,5`, `Cabo Verde1,2,3`, `Gambia4` dans les annexes Excel WHO WMR 2025), suppression des accents/ponctuations, puis recherche dans `who_name`, `wdi_name` et la colonne `aliases` (séparée par `|`).
4. **Périmètre WHO `AFR` vs `EMR` :** ce référentiel couvre les 50 entités de la région OMS `AFR` (47 États souverains + 3 territoires non souverains). Les pays africains rattachés à la région OMS `EMR` (`SDN`, `SOM`, `DJI`, `EGY`, `MAR`, `TUN`, `LBY`) sont intentionnellement hors périmètre `AFR` par défaut ; les ajouter explicitement si le périmètre comparatif est étendu à toute l'Afrique.

## Cas ambigus et divergences identifiés

| ISO3 | Libellé OMS (`GHO`) | Libellé WDI | Type d'ambiguïté / Règle |
|---|---|---|---|
| `COG` | Congo | Congo, Rep. | **Homonymie fréquente** avec `COD`. Ne jamais faire de correspondance floue sur « Congo ». |
| `COD` | Democratic Republic of the Congo | Congo, Dem. Rep. | Variantes fréquentes : *DRC*, *DR Congo*, *Congo-Kinshasa*, *Zaïre*. |
| `GMB` | Gambia | Gambia, The | Article défini en suffixe dans WDI. |
| `TZA` | United Republic of Tanzania | Tanzania | Nom officiel long côté OMS vs nom court côté WDI. **Piège WMR 2025 :** certaines annexes listent séparément `United Republic of Tanzania (Mainland)` et `United Republic of Tanzania (Zanzibar)` ; une normalisation naïve vers `TZA` créerait des doublons `(iso3, year)` (traiter/agréger explicitement en T14). |
| `CIV` | Cote d'Ivoire *(GHO)* / Côte d’Ivoire *(WMR)* | Cote d'Ivoire | GHO et WDI utilisent l'ASCII `Cote d'Ivoire`, tandis que les annexes WHO WMR 2025 utilisent `Côte d'Ivoire` et `Côte d’Ivoire` (`U+2019`). Les deux variantes figurent dans `aliases`. |
| `CPV`, `COG`, `GMB` | Cabo Verde, Congo, Gambia | *(voir ci-dessus)* | **Notes de bas de page WMR 2025 :** chaînes telles que `Cabo Verde1,2,3`, `Congo1,5`, `Gambia4` dans les annexes Excel — supprimer les chiffres/virgules de fin avant normalisation (sinon `Congo1,5` devient `congo15`). |
| `CPV` | Cabo Verde | Cabo Verde | Ancien libellé *Cape Verde* encore présent dans certains jeux historiques. |
| `SWZ` | Eswatini | Eswatini | Ancien libellé *Swaziland* dans les séries antérieures à 2018. |
| `STP` | Sao Tome and Principe | Sao Tome and Principe | Variantes accentuées (`São Tomé and Príncipe`). |
| `MYT`, `REU`, `SHN` | Mayotte, Reunion, St Helena… | *(absent)* | Territoires non souverains présents dans OMS `AFR`, absents de WDI (`is_sovereign_state = false`). À exclure par défaut du panel comparatif national. |
