# Contrat de données — proposition à valider

**Statut :** version de travail T01. Les champs, unités et mesures principales sont fixés ci-dessous pour permettre aux autres tickets d’avancer. Les cases d’approbation nominatives en fin de page restent à compléter par les membres.

## Règles communes

- Chaque ligne porte le champ run_id de l’exécution qui l’a produite.
- iso3 est le code pays ISO alpha-3 en majuscules (ex. CMR); country_name est le nom harmonisé.
- year est l’année civile représentée; les prédictions utilisent year_target.
- Une valeur inconnue est NULL, jamais zéro. Zéro signifie une mesure réelle égale à zéro.
- Toute conversion d’unité depuis une source doit être décrite dans son mapping.
- Les vues current exposent le dernier run réussi; les tables sous-jacentes conservent les runs.

## Table Silver principale

### silver.panel_country_year

**Grain :** un pays × une année × un run. **Clé primaire proposée :** (run_id, iso3, year).

| Colonne | Type PostgreSQL | Obligatoire | Sens / unité |
|---|---|---:|---|
| run_id | text | oui | Identifiant de run Airflow |
| iso3 | char(3) | oui | Code pays ISO alpha-3 |
| country_name | text | oui | Nom harmonisé |
| who_region | text | non | Région OMS harmonisée |
| year | smallint | oui | Année civile |
| cases_estimated | numeric(18,4) | non | Cas estimés; conserver les décimales de la source |
| cases_reported | bigint | non | Cas rapportés |
| incidence_per_1000_at_risk | numeric(12,4) | non | Cas pour 1 000 personnes à risque |
| population | bigint | non | Personnes |
| rain_mm_mean | numeric(12,4) | non | Pluie moyenne en mm; période à préciser |
| temp_c_mean | numeric(8,4) | non | Température moyenne en °C; période à préciser |
| gdp_per_capita | numeric(18,4) | non | PIB/habitant; indicateur et base monétaire WDI à confirmer |
| rural_share_pct | numeric(7,4) | non | Population rurale, % de 0 à 100 |
| health_spend_pct_gdp | numeric(7,4) | non | Dépenses de santé, % du PIB |
| itn_coverage_pct | numeric(7,4) | non | Couverture moustiquaires, %; dénominateur à confirmer |

Les champs absents de la source restent NULL. Une enquête ponctuelle ne devient pas une valeur annuelle nationale sans méthode d’agrégation explicitée.

### Définitions source retenues pour le panel

- OMS GHO : cases_estimated = MALARIA_EST_CASES; cases_reported = MALARIA_CONF_CASES; incidence_per_1000_at_risk = MALARIA_EST_INCIDENCE. Les cas estimés et confirmés sont des mesures différentes et ne forment pas une seule série.
- OMS GHO : itn_coverage_pct = MALARIA_ITN_COVERAGE, soit l’accès aux moustiquaires imprégnées en pourcentage; ne pas le confondre avec MALARIA_ITN_USE.
- Banque mondiale WDI : gdp_per_capita = NY.GDP.PCAP.CD, dollars US courants par personne. La valeur est nominale; ne pas la mélanger avec un indicateur en dollars constants ou en parité de pouvoir d’achat.
- Climat : rain_mm_mean désigne la moyenne spatiale, au Cameroun, des précipitations annuelles par pixel, en mm pour l’année civile. temp_c_mean désigne la moyenne spatiale de la température moyenne annuelle, en °C. La source et la méthode de masque géographique seront inscrites au mapping T07.

## Tables Analytics

Toutes les tables incluent run_id. Les clés proposées indiquent le grain des lignes.

| Table | Clé proposée | Champs de résultat |
|---|---|---|
| analytics.d1_trends | (run_id, iso3, year) | Cas estimés, incidence/1000, rang d’incidence |
| analytics.d2_notification | (run_id, iso3, year) | Cas estimés, cas rapportés, taux de notification % (peut dépasser 100), écart signé %, rang d’écart |
| analytics.g_coefficients | (run_id, model, variable) | Modèle G1/G2, variable, coefficient, p-value, R² |
| analytics.p1_predictions | (run_id, iso3, year_target) | Incidence prédite, baseline « incidence de l’année précédente », incidence observée (nullable avant observation réelle), toutes par 1 000 personnes à risque |
| analytics.p2_scores | (run_id, iso3, year_target) | Score de risque [0,1], classe prédite, seuil utilisé dans decision_threshold |
| analytics.r1_priority | (run_id, iso3, scenario) | Rang, scénario (low/medium/high), score, sélection, bénéfice attendu |
| analytics.r2_threshold_cost | (run_id, threshold, scenario) | Seuil, scénario, coûts faux positifs/négatifs, coût total |

Propositions de types analytiques : coefficient numeric(20,8), score/seuil numeric(8,7), p-value/R² numeric(12,10), comptages bigint. Ajouter une dimension de groupe/période si un run produit plusieurs classements. G1/G2 décrivent des associations, pas une causalité.

## Contrôles qualité proposés

- run_id, iso3 et year obligatoires dans le panel; ISO3 composé de trois lettres majuscules.
- Clés uniques selon le grain déclaré.
- Comptages, population, incidence et coûts non négatifs; les couvertures sont entre 0 et 100; score/seuil entre 0 et 1.
- Le taux rapporté/estimé peut dépasser 100; l’écart estimé moins rapporté est signé et peut être négatif.
- Si les cas rapportés dépassent les cas estimés, signaler pour examen mais ne pas rejeter automatiquement : l’écart peut être légitime.
- Si le dénominateur du taux de notification est zéro ou absent, le taux vaut NULL.
- Aucune imputation silencieuse dans Silver; toute imputation doit être nommée et documentée.

## Échantillon fictif

[sample_panel_country_year.json](samples/sample_panel_country_year.json) contient deux lignes entièrement synthétiques; ce ne sont pas des observations réelles du Cameroun ou d’une source officielle. Le fichier sert uniquement au développement des transformations.

## Notes restantes pour les mappings et les analyses

1. Le mapping MII conserve le dénominateur et la définition de l’indicateur OMS.
2. T07 fixe la source climat, son calendrier et sa règle de découpage géographique.
3. Le ticket R1 suppose une seule année cible par run; si plusieurs années sont analysées dans un même run, T20 doit ajouter year_target à la table et à sa clé. T20 précise aussi l’unité monétaire, le budget et la convention de bénéfice.
4. Les quatre membres doivent approuver cette version du contrat.

## Approbation T01

- [ ] Joan — relu et approuvé
- [ ] Leslie — relu et approuvé
- [ ] Amine — relu et approuvé
- [x] Xavier — relu et approuvé

Après validation, reporter les choix confirmés dans les mappings et les scripts DDL de T04.

