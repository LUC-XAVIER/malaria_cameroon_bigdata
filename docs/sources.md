# Sources de données : licences, citations et accès

> Ticket **T05 · Documenter licences et accès DHS** (Leslie, S0)
> Vérification documentaire mise à jour : 2026-12-23 pour les pages WHO, MAP et World Bank indiquées ci-dessous. L’accès DHS reste à confirmer manuellement par Leslie.
> Légende : ✅ vérifié sur la page officielle · ⚠️ à confirmer manuellement

Ce document dit, pour chaque source du projet, **si l'on a le droit de l'utiliser, comment la citer et quelles restrictions s'appliquent**. Il sert de référence au manifeste de provenance (T10) et à la page « Sources » du rendu final.

## Synthèse

| Source | Usage dans le projet | Licence | Inscription | Redistribution des fichiers bruts | Statut |
|---|---|---|---|---|---|
| OMS – Global Health Observatory (GHO) | Cas, décès, incidence (national, annuel) | Conditions des jeux WHO; examiner la fiche/source de chaque indicateur | Non | Selon la source et les conditions applicables; citation requise | ⚠️ |
| Malaria Atlas Project (MAP) | Cartes raster et estimations modélisées | CC BY 3.0 pour les cartes; citation de chaque jeu | Non | Cartes avec attribution; données tierces selon leur source | ✅ |
| Package R `malariaAtlas` | Outil d'extraction MAP (T11) | MIT (code) | Non | — | ✅ |
| DHS / MIS (EDS Cameroun) | Indicateurs ménages (moustiquaires, fièvre, richesse) | Conditions DHS Program | **Oui, avec validation du projet** | **Non** | ⚠️ |
| WorldPop | Population maillée | CC BY 4.0 | Non | Oui, avec citation | ✅ |
| Banque mondiale – WDI | Indicateurs socio-économiques nationaux | CC BY 4.0 pour le jeu; vérifier les sources tierces par indicateur | Non | Oui, sauf exceptions par indicateur | ✅ |
| CHIRPS v3.0 (retenu T07) | Précipitations (1981–2025) | Domaine public (renonciation CC0) | Non | Oui | ✅ |
| CHIRTSmax.CDR (profilé T07) | Température maximale mensuelle (1983–2016) | Domaine public / accès ouvert CHC | Non | Oui, avec citation | ✅ |
| ERA5 / Copernicus CDS (option 2017–2024) | Température, humidité | Licence propre à chaque jeu de données | **Oui (compte CDS)** | Selon la licence du jeu | ⚠️ |
| geoBoundaries `gbOpen` (retenu T07) | Limites administratives | CC BY 3.0 (CMR vérifié) ; CC BY 4.0 ou ODbL selon limite | Non | Oui, avec attribution | ✅ |
| GADM (écarté en T07) | Limites administratives | Non commercial, **redistribution interdite** | Non | **Non** sans autorisation | ✅ |

La source précipitations (**CHIRPS v3.0**, CC0, 1981–2025) et la source des limites administratives (**geoBoundaries `gbOpen`**, licence **CC BY 3.0** vérifiée sur la fiche `CMR-ADM0-59405334`) ont été retenues en T07 (Xavier). Pour la température, **CHIRTSmax.CDR** est librement accessible sans inscription mais s'arrête en 2016 (`1983–2016`) ; **ERA5-Land (Copernicus CDS)** reste l'option si la période `2017–2024` est requise. Voir [notebooks/07_exploration_climat_limites_iso3.ipynb](../notebooks/07_exploration_climat_limites_iso3.ipynb).

## Règles pour le dépôt Git

1. **Aucune donnée DHS/MIS dans Git**, même un extrait. Les fichiers restent dans le stockage Bronze local ou S3, hors du dépôt.
2. Les identifiants (DHS, Copernicus CDS) passent **uniquement par des variables d'environnement** (`.env`, jamais commité), conformément à T10.
3. Chaque fichier écrit dans Bronze doit porter dans son manifeste : la source, l'URL, la licence, la date d'accès et la citation (voir T10).
4. Les tableaux de bord et le rapport affichent les citations ci-dessous.

---

## 1. OMS – Global Health Observatory (GHO) ✅

- **Accès** : API OData publique, sans inscription : `https://ghoapi.azureedge.net/api/`. Documentation : https://www.who.int/data/gho/info/gho-odata-api
- **Conditions d'usage** : appliquer les [termes WHO pour les jeux de données](https://data.who.int/about/data/terms-and-conditions) et la [politique WHO sur l’usage et le partage des données](https://data.who.int/about/data/data-policy). Vérifier la source attribuée pour chaque indicateur : un jeu tiers peut avoir ses propres conditions. Ne pas laisser entendre que l'OMS approuve le projet ou ses résultats.
- **Usage commercial** : non accordé explicitement. Un projet académique non commercial est couvert.
- **Citation exigée** (format OMS) : *WHO, titre du jeu de données, année, date d'accès, mention du ou des pays ayant fourni les données.*
  - Exemple : *World Health Organization. Global Health Observatory – Estimated number of malaria cases (MALARIA_EST_CASES), 2026. Consulté le 2026-12-10. Données fournies par la République du Cameroun.*
- **Contact** : gho_info@who.int

## 2. Malaria Atlas Project (MAP) ✅

- **Accès** : sans inscription. Géoserveur OGC : `https://data.malariaatlas.org/geoserver/ows` (WCS pour les rasters, WFS pour les vecteurs).
- **Licence** : les cartes MAP sont sous **Creative Commons Attribution 3.0 Unported (CC BY 3.0)**. Voir la [politique d’accès ouvert MAP](https://malariaatlas.org/open-access-policy/).
  - La politique précise : « There are no restrictions to access or use of the data », mais demande de citer la source d'origine (indiquée avec chaque téléchargement).
  - Les données d'enquêtes et de cas ne sont pas la propriété de MAP : les conditions de leur source d'origine peuvent s'ajouter.
- **Citation** : citer le jeu de données (référence fournie avec chaque téléchargement ; à recopier dans le manifeste) **et** l'outil d'accès :
  - *Pfeffer D., Lucas T., May D., et al. (2018). malariaAtlas: an R interface to global malariometric data hosted by the Malaria Atlas Project. Malaria Journal 17(1), 352. doi:10.1186/s12936-018-2500-5*
- **Package R `malariaAtlas`** : version 1.7.0 sur CRAN (publiée le 2026-03-27), licence **MIT**. https://cran.r-project.org/package=malariaAtlas

## 3. DHS / MIS – Enquêtes Démographiques et de Santé ⚠️

> Le site dhsprogram.com bloque les accès automatisés (HTTP 403). Les points ci-dessous viennent du fonctionnement connu du DHS Program et **doivent être vérifiés par Leslie dans un navigateur** :
> - https://dhsprogram.com/data/Access-Instructions.cfm
> - https://dhsprogram.com/data/terms-of-use.cfm

- **Accès** : inscription obligatoire sur https://dhsprogram.com/data/new-user-registration.cfm, avec **titre et description du projet**, puis demande pour le pays (Cameroun) et les types de fichiers voulus. ⚠️ Délai de validation à confirmer.
- **Restrictions habituelles** ⚠️ :
  - données réservées au projet déclaré ;
  - **pas de redistribution** à des tiers, y compris dans un dépôt Git ;
  - chaque membre de l'équipe qui manipule les microdonnées doit en principe avoir son propre accès ;
  - les coordonnées GPS des grappes font l'objet d'une demande séparée.
- **Enquêtes disponibles pour le Cameroun** ✅ (API DHS, `GET https://api.dhsprogram.com/rest/dhs/surveys?countryIds=CM`, consultée le 2026-12-10) :

  | SurveyId | Type | Collecte terrain | Publication | Intérêt paludisme |
  |---|---|---|---|---|
  | CM1991DHS | DHS | 1991-04 → 1991-09 | 1992-12 | Faible (avant les MII) |
  | CM1998DHS | DHS | 1998-02 → 1998-06 | 1999-03 | Faible |
  | CM2004DHS | DHS | 2004-02 → 2004-08 | 2005-06 | Moyen |
  | CM2011DHS | DHS (EDS-MICS) | 2011-01 → 2011-08 | 2012-12 | Élevé |
  | CM2018DHS | DHS | 2018-06 → 2018-12 | 2020-06 | Élevé |
  | **CM2022MIS** | **MIS** | 2022-08 → 2022-11 | 2023-10 | **Très élevé** (enquête dédiée au paludisme) |

  **Priorité de la demande : CM2022MIS, CM2018DHS et CM2011DHS**, qui couvrent la période des rasters MAP (2000-2024) et des séries OMS.
- **Citation** : ⚠️ reprendre la citation recommandée indiquée dans le rapport final de chaque enquête utilisée.
- **Alternative sans inscription** : l'**API DHS** (`https://api.dhsprogram.com/rest/dhs/`) répond sans compte (testé le 2026-12-10 : HTTP 200 sur `/surveys` et `/data`). Elle donne des indicateurs déjà agrégés (par exemple : % d'enfants dormant sous MII, par région), sans microdonnées. ⚠️ Vérifier ses conditions d'usage ; elle peut suffire si la demande d'accès tarde.

### Statut de la demande d'accès

| Étape | Statut | Date | Commentaire |
|---|---|---|---|
| Compte créé sur dhsprogram.com | ☐ à faire par Leslie | | Nécessite le compte personnel du demandeur |
| Demande envoyée (projet + Cameroun) | ☐ pas encore envoyée | | Formulaire prêt : [demande-acces-dhs.md](demande-acces-dhs.md); établissement, encadrant et date de fin à renseigner |
| Réponse reçue | ☐ | | |

**Blocage actuel** : la soumission doit être faite par Leslie avec son compte DHS; le dépôt ne contient ni ses identifiants, ni les champs personnels restés entre crochets. La demande n’a pas été envoyée. T08 peut utiliser des indicateurs agrégés via l’API DHS, après vérification de ses conditions, sans intégrer de microdonnées.

## 4. WorldPop ✅

- **Licence** : **CC BY 4.0**. Usage commercial et non commercial, copie, redistribution et adaptation autorisés, avec attribution. Source : https://www.worldpop.org/faq/
- **Citation** : citer www.worldpop.org **et** la citation ou le DOI fournis sur la page de chaque jeu téléchargé.
- **À noter** : une pause des téléchargements est annoncée du **15 au 18 décembre 2026**.

## 5. Banque mondiale – World Development Indicators (WDI) ✅

- **Licence** : le [catalogue officiel WDI](https://datacatalog.worldbank.org/search/dataset/0037712/world-development-indicators) indique **CC BY 4.0** pour le jeu. Vérifier les restrictions des sources tierces au niveau de chaque indicateur retenu.
- **Exception** : certains indicateurs proviennent de tiers et **ne peuvent pas être redistribués** sans accord. Il faut vérifier le champ « License » ou « Source » de chaque indicateur retenu.
- **Citation** : *The World Bank: nom du jeu de données : source (si connue).*
  - Exemple : *The World Bank: World Development Indicators: GDP per capita (NY.GDP.PCAP.CD).*

## 6. Climat (retenu en T07)

### CHIRPS v3.0 – précipitations ✅
- **Licence** : domaine public (« Pete Peterson has waived all copyright and related or neighboring rights to CHIRPS »). Source : https://www.chc.ucsb.edu/data/chirps
- **Citation recommandée** : *Funk C. et al. (2015). The climate hazards infrared precipitation with stations — a new environmental record for monitoring extremes. Scientific Data 2, 150066.*
- **À noter** : la production de CHIRPS v2 **s'arrête après décembre 2026** et CHIRPS v3.0 est disponible (`1981–2025`, rasters annuels globaux et mensuels Afrique en `0.05°`, https://www.chc.ucsb.edu/data/chirps3).

### CHIRTSmax.CDR – température maximale mensuelle ✅
- **Accès** : sans inscription (`https://data.chc.ucsb.edu/products/CHIRTS/monthly/CHIRTSmax.CDR/`, 408 rasters mensuels `1983-01` → `2016-12`, résolution `0.05°`).
- **Licence** : données ouvertes CHC (UCSB), librement réutilisables avec citation.
- **Citation recommandée** : *Verdin A., Funk C., Peterson P., Landsfeld M., Tuholske C., Grace K. (2020). Development and validation of the CHIRTS-daily quasi-global high-resolution daily temperature data set. Scientific Data 7, 303.*
- **Limite** : la série publique s'arrête en **décembre 2016** ; pour `2017–2024`, utiliser ERA5-Land (Copernicus CDS) ou conserver `temp_c_mean = NULL`.

### ERA5 / Copernicus Climate Data Store ⚠️ (option 2017–2024)
- **Accès** : **inscription obligatoire** (nom, e-mail, pays, secteur), puis clé API à placer dans `.env`.
- **Licence** : définie pour chaque jeu de données. ⚠️ Relever le champ « Licence » de la page du jeu ERA5 retenu et accepter la licence dans le compte CDS.
- **Interdit** : laisser entendre que l'ECMWF ou l'UE approuvent le projet.
- Source : https://cds.climate.copernicus.eu/disclaimer-privacy

## 7. Limites administratives (retenu en T07)

### geoBoundaries ✅ (recommandé)
- **Licence** : les limites « gbOpen » sont sous des licences compatibles CC BY 4.0 ou ODbL, et **chaque limite a sa propre fiche** (source et licence) à vérifier pour le Cameroun.
- **Attribution exigée** : mentionner « geoBoundaries » avec un lien vers www.geoboundaries.org.
- **Citation** : *Runfola D. et al. (2020). geoBoundaries: A global database of political administrative boundaries. PLoS ONE 15(4): e0231866. doi:10.1371/journal.pone.0231866*

### GADM ✅ (déconseillé)
- **Licence** : « freely available for academic use and other non-commercial use. **Redistribution or commercial use is not allowed without prior permission.** » Source : https://gadm.org/license.html
- Les cartes produites peuvent figurer dans un article académique, mais les fichiers ne doivent pas être redistribués (dépôt, image Docker, export Superset).

---

## Points ouverts

- [ ] Leslie : vérifier dans un navigateur les conditions DHS et la liste des enquêtes Cameroun, puis compléter les ⚠️ de la section 3.
- [ ] Leslie : créer le compte DHS et envoyer la demande ; mettre à jour le tableau de statut.
- [x] Xavier (T07) : choisir la source climat et la source des limites ; vérifier la licence de la fiche geoBoundaries Cameroun (`CMR-ADM0-59405334` : Creative Commons Attribution 3.0 License). Précipitations = CHIRPS v3.0 (1981–2025) ; limites = geoBoundaries `gbOpen` ; température = CHIRTSmax.CDR (1983–2016, sans compte) ou ERA5-Land si 2017–2024 requis.
- [ ] Amine (T08) : vérifier la licence de chaque indicateur WDI retenu.
- [ ] Équipe : confirmer que le projet est **non commercial**, condition nécessaire pour les données OMS.
