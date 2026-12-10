# T06 · Exploration OMS (GHO) et Malaria Atlas (MAP) – compte rendu

> Ticket **T06 · Explorer WHO et Malaria Atlas** (Leslie, S1). Exploration réalisée le 2026-12-10.
> Notebooks : [t06_01_who_gho_profilage.ipynb](../../notebooks/t06_01_who_gho_profilage.ipynb) · [t06_02_map_catalogue_pilote.ipynb](../../notebooks/t06_02_map_catalogue_pilote.ipynb)
> Fichiers produits : [who_gho_cmr_profil.csv](who_gho_cmr_profil.csv) · [map_catalogue.csv](map_catalogue.csv)

## En bref

| | OMS – GHO | Malaria Atlas Project |
|---|---|---|
| Accès | API OData REST, sans compte | Géoserveur OGC (WCS/WFS), sans compte |
| Contenu utile | 25 indicateurs paludisme avec données pour le Cameroun | 161 rasters, dont 31 paludisme et 19 interventions |
| Échelle spatiale | **Nationale uniquement** | Pixel d'environ 5 km |
| Période | 2000-2025 (estimations) ; 2011-2025 (données déclarées) | 2000-2024 ou 2000-2025 selon la version |
| Pas de temps | Annuel | Annuel |
| Qualité | Aucune anomalie détectée ; un trou en 2014 | Aucune anomalie détectée |
| Pilote | — | ✅ **Réussi** : PfPR₂₋₁₀, Cameroun, 2022 |
| Licence | Conditions OMS, usage non commercial | CC BY 3.0 |

## 1. OMS – Global Health Observatory

### Couverture
- **38 indicateurs** paludisme dans le GHO : **25 ont des données** pour le Cameroun, 13 n'en ont aucune. Ces 13 sont d'anciens codes (`MALARIA001`-`005`, `WHS*`, `MDG_*`, `SDGMALARIA`) remplacés par la famille `MALARIA_*`, plus `MALARIA_IMPORTED` et `MALARIA_IRS_COVERAGE`.
- **Indicateurs recommandés pour le projet** :

| Code | Contenu | Période | Intervalle de confiance |
|---|---|---|---|
| `MALARIA_EST_CASES` | Cas estimés | 2000-2025 | Oui |
| `MALARIA_EST_INCIDENCE` | Incidence pour 1 000 personnes à risque | 2000-2025 | Oui |
| `MALARIA_EST_DEATHS` | Décès estimés | 2000-2025 | Oui |
| `MALARIA_EST_MORTALITY` | Mortalité pour 100 000 habitants | 2000-2025 | Oui |
| `MALARIA_CONF_CASES` | Cas confirmés déclarés | 2011-2025, **2014 manquant** | Non |
| `MALARIA_RDT_POS`, `MALARIA_MICR_POS` | Positifs par TDR et par microscopie | 2011-2025 et 2015-2025 | Non |
| `MALARIA_ITN_USE` | Usage des MII (%) | 2000-2024 | Non |
| `MALARIA_ITN_COVERAGE` | Accès aux MII (%) | 2000-2025 | Non |
| `MALARIA_IPTP3_COVERAGE` | Femmes enceintes ayant reçu 3 doses de TPI (%) | 2012-2025 | Non |

- Le profil complet de chaque indicateur (années, trous, doublons, date de mise à jour) est dans [who_gho_cmr_profil.csv](who_gho_cmr_profil.csv).

### Qualité
- **Aucun doublon** (pays, année).
- **Aucune valeur négative**, aucun pourcentage hors de 0-100, et **`Low ≤ valeur ≤ High`** est toujours respecté.
- Cohérence entre indicateurs : cas confirmés = positifs microscopie + positifs TDR, **exactement**, chaque année.
- Points d'attention :
  - **2014 manque** dans `MALARIA_CONF_CASES` ;
  - 2011-2013 : de très faibles valeurs (18 000 à 67 000 cas confirmés, contre environ 1,2 million en 2015), sans microscopie. C'est probablement une **déclaration incomplète**, pas une baisse réelle ;
  - les estimations (environ 7 millions de cas) et les cas confirmés (environ 3 millions) mesurent des choses différentes. Il ne faut **pas les comparer comme une même série**.
- La colonne `Value` est un texte (« 7 302 889 [5 574 000-9 405 000] ») : **utiliser `NumericValue`, `Low` et `High`**.

### Provenance
- URL : `https://ghoapi.azureedge.net/api/{CODE}?$filter=SpatialDim eq 'CMR'`
- Le champ `Date` donne la date de mise à jour par l'OMS : **2026-12-09** pour les estimations, c'est-à-dire la veille de l'exploration ; 2026-01-23 pour `MALARIA_ITN_USE`.
- **Les estimations sont révisées sur toute la série à chaque mise à jour.** Chaque extraction doit donc être conservée sous son `run_id` avec la date `Date`, et il ne faut jamais mélanger deux versions.
- La connexion à l'API a été **instable** pendant l'exploration (coupures SSL et DNS). Les reprises automatiques avec délai croissant ont résolu le problème.

## 2. Malaria Atlas Project

### Catalogue (équivalent de `listRaster()`)
- **161 rasters** répartis en 5 espaces : `Explorer` (101), `Malaria` (31), `Interventions` (19), `Accessibility` (6), `Blood_Disorders` (4). Liste complète : [map_catalogue.csv](map_catalogue.csv).
- Les identifiants `Malaria__AAAAMM_...` contiennent la **version de publication**. Pour un même indicateur coexistent les versions `202206`, `202406`, `202508` et `202608`.
- **Dernières versions des indicateurs clés** :

| dataset_id | Contenu | Période |
|---|---|---|
| `Malaria__202608_Global_Pf_Parasite_Rate` | Prévalence P. falciparum 2-10 ans | 2000-2025 |
| `Malaria__202608_Global_Pf_Incidence_Rate` | Incidence P. falciparum | 2000-2025 |
| `Malaria__202608_Global_Pf_Incidence_Count` | Nombre de cas P. falciparum | 2000-2025 |
| `Malaria__202508_Global_Pf_Mortality_Rate` | Mortalité P. falciparum | 2000-2024 |
| `Malaria__202508_Global_Pf_Mortality_Count` | Nombre de décès P. falciparum | 2000-2024 |

Tous ont une résolution d'environ 5 km (0,0417°) et un pas de temps annuel.

### Extraction pilote ✅
- **Raster** : `Malaria__202508_Global_Pf_Parasite_Rate`, année 2022, rectangle englobant du Cameroun (latitude 1,6-13,1 ; longitude 8,4-16,2).
- **Méthode** : WCS 2.0.1 `GetCoverage`, format GeoTIFF. Fichier de 1,67 Mo, 187 × 276 pixels.
- **4 bandes** : `Data` (valeur), `Mask: Sparsely Populated` (vide sur cette zone), `LCI` et `UCI` (intervalle de confiance). Valeur « sans donnée » : `-9999`.
- **Résultats** : 96,3 % de pixels valides (le reste est l'océan). Prévalence moyenne de **29,5 %** (entre 5,8 % et 74,6 %).
- **Contrôles** : 0 valeur hors de [0, 1], 0 pixel où `LCI > Data`, 0 pixel où `Data > UCI`.
- **SHA-256** : `53b34d5a475ecad2a9656b3b09c32ab9d0c09b86f3ed5b285a026adc736ad9bc`. Le fichier et son manifeste sont dans `data/pilot/map/`, qui est ignoré par Git.

### Points d'attention
- **Cassure aux frontières** : MAP calibre ses estimations par pays. On voit une ligne nette sur la frontière sud (vers 2,2° N). Il faut **découper au contour du Cameroun et des régions** (T13), pas au rectangle.
- Le GeoTIFF renvoyé est **non compressé, tuilé, en float32**. Il faudra `rasterio` ou `terra` dans les conteneurs ; il n'est pas installé sur ce poste, d'où le petit lecteur maison dans le notebook.
- **WFS** répond aussi (catalogue vectoriel disponible), mais n'a pas été exploré : il reste optionnel, comme le prévoit T11.

## 3. Conséquences pour les tickets suivants

| Ticket | Recommandation |
|---|---|
| **T10** Connecteur REST | Reprises avec délai croissant (instabilité observée), filtre OData `$filter`, conservation du champ `Date` de l'OMS dans le manifeste |
| **T11** MAP avec `malariaAtlas` | Paramètres : `dataset_id` (avec version), pays, année. Le WCS fonctionne sans R ; `malariaAtlas::getRaster()` reste la méthode prévue par le ticket |
| **T12** Qualité Bronze | Règles validées ici : pas de doublon (pays, année) ; valeurs ≥ 0 ; pourcentages et proportions dans les bornes ; `Low ≤ valeur ≤ High` ; avertissement en cas d'année manquante ; cohérence confirmés = TDR + microscopie (non bloquant) |
| **T13** zonal_stats (Xavier) | Découpage au contour exact ; ignorer `-9999` ; utiliser la bande 1 (`Data`) |
| **T16** YAML (Xavier) | Liste d'indicateurs OMS recommandés ci-dessus ; figer la version MAP (`202508` ou `202608`) |

## 4. Critères d'acceptation

- [x] **Couverture** consignée (sections 1 et 2, fichiers CSV)
- [x] **Qualité** consignée (contrôles OMS et MAP)
- [x] **Provenance** consignée (URL, date de mise à jour, SHA-256, manifeste, licence)
- [x] **Pilote réussi** (extraction MAP Cameroun 2022)
