# Demande d'accès aux données DHS/MIS – texte prêt à copier

> Ticket **T05**. À envoyer par **Leslie** depuis son propre compte, sur https://dhsprogram.com/data/new-user-registration.cfm
> Le formulaire est en anglais : le texte à copier est donc en anglais. La traduction suit en dessous.
> Remplacer les champs entre crochets avant l'envoi.

## Champs du formulaire

- **Project title** : Spatio-temporal analysis of malaria burden and its determinants in Cameroon using a big data pipeline
- **Country requested** : Cameroon. Surveys: **2022 MIS, 2018 DHS, 2011 DHS** (in priority), plus 2004 DHS if possible. Standard datasets: Household, Individual/Women, Children, Household Member. GPS datasets: not requested at this stage.
- **Institution** : [nom de l'école ou de l'université]
- **Supervisor** : [nom de l'encadrant]

## Project description (à copier)

> This is a non-commercial academic project carried out by a team of [N] students at [institution], under the supervision of [supervisor].
>
> We are building a data pipeline that combines public sources on malaria in Cameroon: WHO Global Health Observatory statistics, Malaria Atlas Project rasters, climate data, WorldPop population estimates and World Bank indicators. Our goal is to describe trends in malaria burden between regions and over time, and to study its association with prevention coverage and socio-economic factors.
>
> We request the Cameroon DHS/MIS datasets to compute survey-weighted regional indicators: insecticide-treated net ownership and use, fever among children under five and treatment-seeking, malaria test results where available, and the household wealth index. These indicators will be aggregated at the region level and used only in combination with the other sources.
>
> The data will be stored only on the team's local and private storage. It will not be published or shared with third parties, and it will not be pushed to any code repository. Only aggregated, non-identifiable results will appear in our reports and dashboards, with the appropriate DHS citation. The data will be used only for this project, which ends in [mois/année].

## Traduction (pour comprendre ce qu'on envoie)

> Projet académique non commercial réalisé par [N] étudiants de [établissement], encadré par [encadrant].
>
> Nous construisons une chaîne de données qui combine des sources publiques sur le paludisme au Cameroun : OMS, Malaria Atlas, climat, WorldPop et Banque mondiale. Le but est de décrire l'évolution du paludisme selon les régions et dans le temps, et d'étudier son lien avec la prévention et les facteurs socio-économiques.
>
> Nous demandons les données DHS/MIS du Cameroun pour calculer, par région et avec les pondérations d'enquête, des indicateurs : possession et usage de moustiquaires, fièvre chez les moins de 5 ans et recours aux soins, tests de paludisme, et indice de richesse.
>
> Les données restent sur notre stockage privé. Elles ne sont ni publiées, ni partagées, ni poussées sur un dépôt de code. Seuls des résultats agrégés et anonymes apparaissent dans nos rendus, avec la citation DHS. L'usage se limite à ce projet, qui se termine en [mois/année].

## Après l'envoi

1. Noter la date d'envoi dans [sources.md](sources.md), section 3, tableau « Statut de la demande d'accès ».
2. À la réponse, noter la date et les fichiers accordés.
3. **Ne jamais** mettre l'identifiant ou le mot de passe DHS dans le code : utiliser le fichier `.env`.
