# Contrat de données — proposition à valider

**Statut :** brouillon T01. Les quatre membres doivent approuver les choix ouverts avant que T04 implémente le DDL.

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

## Tables Analytics

Toutes les tables incluent run_id. Les clés proposées indiquent le grain des lignes.

| Table | Clé proposée | Champs de résultat |
|---|---|---|
| analytics.d1_trends | (run_id, iso3, year) | Cas estimés, incidence/1000, rang d’incidence |
| analytics.d2_notification | (run_id, iso3, year) | Cas estimés, cas rapportés, taux de notification % (peut dépasser 100), écart signé %, rang d’écart |
| analytics.g_coefficients | (run_id, model, variable) | Modèle G1/G2, variable, coefficient, p-value, R² |
| analytics.p1_predictions | (run_id, iso3, year_target) | Prédiction, baseline, observation (nullable avant observation réelle) |
| analytics.p2_scores | (run_id, iso3, year_target) | Score de risque [0,1], classe prédite, seuil utilisé dans decision_threshold |
| analytics.r1_priority | (run_id, iso3, scenario) | Rang, scénario (low/medium/high), score, sélection, bénéfice attendu |
| analytics.r2_threshold_cost | (run_id, threshold, scenario) | Seuil, scénario, coûts faux positifs/négatifs, coût total |

Propositions de types analytiques : coefficient numeric(20,8), score/seuil numeric(8,7), p-value/R² numeric(12,10), comptages bigint. Ajouter une dimension de groupe/période si un run produit plusieurs classements. G1/G2 décrivent des associations, pas une causalité.

## Contrôles qualité proposés

- run_id, iso3 et year obligatoires dans le panel; ISO3 composé de trois lettres majuscules.
- Clés uniques selon le grain déclaré.
- Comptages, population, incidence, taux et coûts non négatifs; pourcentages entre 0 et 100; score/seuil entre 0 et 1.
- Si les cas rapportés dépassent les cas estimés, signaler pour examen mais ne pas rejeter automatiquement : l’écart peut être légitime.
- Si le dénominateur du taux de notification est zéro ou absent, le taux vaut NULL.
- Aucune imputation silencieuse dans Silver; toute imputation doit être nommée et documentée.

## Échantillon fictif

[sample_panel_country_year.json](samples/sample_panel_country_year.json) contient deux lignes entièrement synthétiques; ce ne sont pas des observations réelles du Cameroun ou d’une source officielle. Le fichier sert uniquement au développement des transformations.

## Choix à confirmer avant T04

1. Les quatre membres approuvent-ils le grain, les clés, les noms et les types?
2. Quel indicateur WDI et quelle base monétaire définissent gdp_per_capita?
3. Quel dénominateur définit itn_coverage_pct?
4. Quelle période représentent les moyennes climatiques : année civile, saison ou autre?
5. R1/R2 nécessitent-ils d’autres champs de budget ou de périmètre de classement?

## Approbation T01

- [ ] Joan — relu et approuvé
- [ ] Leslie — relu et approuvé
- [ ] Amine — relu et approuvé
- [ ] Xavier — relu et approuvé

Après validation, reporter les choix confirmés dans les mappings et les scripts DDL de T04.

