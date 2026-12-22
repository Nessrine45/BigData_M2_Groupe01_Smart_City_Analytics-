# Smart City Analytics — NYC 311 Service Requests (2024–2025)

**Module:** Big Data  
**Level:** Master 2 Informatique  
**Group:** Groupe 1/GHEZRAOUI Nesrine  
**Technologies:** Python, PySpark, Apache Spark, JupyterLab, Parquet

> README de présentation et d'exécution du projet. Les informations entre crochets doivent être complétées avec les informations réelles du groupe avant la remise.

---

## 1. Présentation du projet

Ce projet analyse les demandes de service citoyennes enregistrées dans le système **NYC 311** de la ville de New York. L'objectif est d'exploiter un volume important de données avec **Apache Spark et PySpark** afin d'identifier les problèmes les plus fréquents, leur répartition géographique et temporelle, ainsi que les délais de résolution par les services concernés.

La question centrale est :

> Où et quand les problèmes sont-ils signalés à New York, quels types de demandes sont les plus fréquents et dans quelle mesure les services concernés les résolvent-ils rapidement ?

Le travail couvre la préparation et la qualité des données, l'analyse descriptive, les agrégations, les jointures, Spark SQL, les visualisations, les fonctions de fenêtre et les expériences de performance.

## 2. Jeu de données

- **Source :** NYC 311 Service Requests — données publiques de la ville de New York.
- **Période étudiée :** du 1 janvier 2024 au 31 décembre 2025.
- **Fichiers sources :** 24 fichiers CSV mensuels (`NYC_311_2024_01.csv` à `NYC_311_2025_12.csv`).
- **Nombre total d'enregistrements :** 7 113 357.
- **Schéma source :** 13 colonnes.
- **Schéma enrichi :** 18 colonnes après préparation et création de variables analytiques.

Les colonnes sources comprennent notamment `unique_key`, `created_date`, `closed_date`, `complaint_type`, `descriptor`, `agency`, `agency_name`, `borough`, `incident_zip`, `city`, `status`, `latitude` et `longitude`.

Les variables dérivées comprennent notamment les horodatages de création et de fermeture, la cohérence de fermeture, la validité des dates et le délai de résolution en heures.

### Qualité des données — principaux constats

- 7 113 357 enregistrements et 7 113 357 clés uniques dans le jeu préparé.
- Aucun doublon de `unique_key` détecté dans les résultats de contrôle.
- Des valeurs manquantes existent dans plusieurs colonnes, notamment `closed_date`, `descriptor`, `incident_zip`, `city`, `latitude` et `longitude`.
- Les demandes dont la date de fermeture est antérieure à la date de création doivent être exclues des calculs de durée de résolution.
- Les demandes non résolues ne doivent pas être traitées comme des demandes ayant un délai de résolution nul.

Les valeurs ci-dessus sont les résultats observés pendant l'analyse. Elles doivent être reconfirmées après une exécution complète du notebook sur l'environnement de remise.

## 3. Structure du projet

Organisation recommandée du répertoire :

```text
Smart_City_Group1/
├── README.md
├── Smart_City_Group1_NOTEBOOK_COMPLET_FINAL.ipynb
├── data/
│   ├── nyc311_parts/          # 24 fichiers CSV mensuels
│   ├── df_analysis_parquet/   # données préparées au format Parquet
│   └── df_partitioned/        # données partitionnées pour les tests
├── output/
│   ├── figures/               # graphiques générés
│   ├── tables/                # tableaux et résultats exportés
│   └── screenshots/
│       └── spark_ui/           # captures Jobs, Stages, Tasks et Shuffle
└
```

Les répertoires `data/`, les environnements virtuels et les fichiers temporaires volumineux ne doivent généralement pas être poussés sur GitHub. Le dépôt doit contenir le notebook, ce README, les résultats légers utiles et les éléments de présentation autorisés.

## 4. Environnement technique

Environnement utilisé lors du développement :

| Composant | Version / configuration |
|---|---|
| Python | 3.12.1 |
| PySpark / Apache Spark | 4.2.0 |
| Java | Eclipse Temurin / Adoptium 17.0.21 |
| Hadoop Windows | 3.5.0 |
| JupyterLab | 4.6.4 |
| PyArrow | 26.0.1 |
| Système | Windows |

Configuration locale Spark utilisée pendant les expérimentations : `local[1]` et `local[*]`, avec comparaison de plusieurs formats et stratégies de stockage. Les paramètres exacts de mémoire et de partitions sont définis dans les cellules correspondantes du notebook.

### Prérequis

- Python 3.12.
- Java JDK 17 configuré dans `JAVA_HOME`.
- PySpark 4.2.0.
- JupyterLab.
- Hadoop Windows natif si nécessaire pour l'environnement Windows utilisé.
- Espace disque suffisant pour les CSV, les données Parquet et les fichiers temporaires Spark.

Les versions indiquées décrivent l'environnement de développement connu. Vérifier les versions réellement installées sur la machine qui exécutera le projet.

## 5. Installation et exécution

### 5.1. Préparer l'environnement

Dans PowerShell, depuis le dossier du projet :

```powershell
cd D:\Smart_City_Group1
```

Activer l'environnement virtuel existant :

```powershell
& D:\TP_BigData\.venv\Scripts\Activate.ps1
```

Lancer JupyterLab :

```powershell
jupyter lab
```

Si vous configurez un nouvel environnement, installez les dépendances compatibles avec les versions de Python, Java et Spark mentionnées ci-dessus. Ne réutilisez pas aveuglément un environnement virtuel provenant d'une autre machine.

### 5.2. Vérifier les chemins de données

Le notebook doit pouvoir accéder aux 24 fichiers CSV du dossier :

```text
D:\Smart_City_Group1\data\nyc311_parts\
```

Les données préparées sont enregistrées dans :

```text
D:\Smart_City_Group1\data\df_analysis_parquet\
```

Les chemins peuvent devoir être adaptés si le projet est exécuté sur une autre machine.

### 5.3. Exécuter le notebook

1. Ouvrir `Smart_City_Group1_NOTEBOOK_COMPLET_FINAL.ipynb` dans JupyterLab.
2. Vérifier les chemins des données et les paramètres Spark.
3. Choisir **Kernel → Restart Kernel and Run All**.
4. Attendre la fin de toutes les cellules.
5. Vérifier les résultats, les tableaux, les graphiques et les fichiers exportés.
6. En cas d'erreur, conserver le message complet et corriger la cause avant de considérer l'exécution comme validée.

**Important :** les mesures de performance dépendent de la machine, de l'espace disque, du cache, de l'état du système et de la configuration Spark. Les temps obtenus sur deux machines différentes ne sont pas directement comparables.

## 6. Contenu du notebook — les neuf tâches

| Tâche | Contenu |
|---|---|
| Task 1 — Exploration et qualité | Chargement des fichiers, schéma, dimensions, valeurs manquantes, doublons, dates incohérentes, nettoyage et sauvegarde Parquet. |
| Task 2 — Filtrage et cas extrêmes | Filtres métier, conditions combinées, demandes ouvertes, délais longs et interprétation des valeurs extrêmes. |
| Task 3 — Agrégations et indicateurs | Volumes par agence, arrondissement et type de plainte, indicateurs et taux de fermeture. |
| Task 4 — Jointures | Enrichissement par table de référence, types de jointures, contrôle des clés et analyse des correspondances. |
| Task 5 — Spark SQL | Vues temporaires, requêtes SQL, agrégations, `HAVING`, CTE et comparaison avec DataFrame API. |
| Task 6 — Visualisations | Évolution temporelle, comparaisons entre catégories et interprétation des graphiques. |
| Task 7 — Window Functions | Classements, décalages temporels et moyennes mobiles avec les fonctions de fenêtre. |
| Task 8 — Performance | Comparaisons de configurations, CSV/Parquet, cache, partitionnement, jointures et mesures répétées. |
| Task 9 — Analyse spécialisée | Analyses approfondies adaptées aux demandes 311 : tendances, différences géographiques, délais et demandes persistantes. |

## 7. Résultats clés observés

Les principaux résultats obtenus lors des analyses précédentes sont :

- **7 113 357** demandes analysées sur deux années.
- Brooklyn est l'arrondissement qui présente le plus grand volume de demandes dans les résultats observés.
- `Illegal Parking` est le type de plainte le plus fréquent dans les résultats observés.
- NYPD est l'agence associée au plus grand nombre de demandes dans les résultats observés.
- Le nombre de demandes ouvertes ou non résolues dans l'analyse de persistance était de **84 451**.
- Les délais de résolution présentent une forte asymétrie : la médiane observée est nettement inférieure à la moyenne.

Ces résultats sont des repères issus des exécutions de développement et non une garantie que chaque sortie du notebook final a déjà été réexécutée. Les valeurs définitives à présenter doivent être celles produites par l'exécution complète et validée du notebook.

## 8. Performance et Spark UI

Le projet compare notamment :

- `local[1]` et `local[*]`.
- Lecture CSV et lecture Parquet.
- Exécution sans cache et avec cache.
- Données non partitionnées et données partitionnées.
- Jointure standard et Broadcast Join lorsque la taille de la table de référence le justifie.

Pour chaque configuration, effectuer au moins trois mesures dans des conditions comparables, mesurer une action Spark réelle, puis calculer la moyenne et une mesure de dispersion. Vérifier que les résultats produits par les variantes sont identiques.

Les captures Spark UI doivent être ajoutées dans `output/screenshots/spark_ui/`. Elles doivent provenir de l'exécution réelle et illustrer, selon les besoins, les Jobs, Stages, Tasks, le plan SQL et les échanges Shuffle.

## 9. Équipe et contributions

À compléter par le groupe avec les informations exactes :

- **Coordinateur :** [GHEZRAOUI Nesrine]
- **Enseignant / encadrant :** [BOUTARENE Wissem]
- **Date d'extraction des données :** [15/12/2026]
- **Machine de test :** [Intel Core i5-8350U @ 1.70 GHz, 8 Go,Windows 11]

Ne laissez pas les champs entre crochets dans la version remise.

## 10. Limites et précautions d'interprétation

- Une valeur extrême de délai de résolution n'est pas automatiquement une erreur : elle peut représenter un dossier réellement ancien.
- Les demandes sans date de fermeture ne doivent pas être incluses dans les statistiques de durée de résolution comme si elles étaient résolues.
- Les données manquantes de localisation limitent certaines analyses géographiques.
- Les comparaisons de performance doivent conserver les mêmes données, la même action Spark et des conditions de mesure aussi proches que possible.
- Les résultats doivent être interprétés comme des observations du jeu de données et non comme une preuve de causalité.

## 11. Conclusion

Ce projet met en pratique une chaîne d'analyse Big Data avec PySpark sur plusieurs millions de demandes NYC 311. Il combine contrôle de qualité, transformations distribuées, analyses métier, SQL, visualisation, fonctions de fenêtre et expérimentation de performance. L'objectif final est de transformer les demandes citoyennes en indicateurs compréhensibles permettant d'étudier les besoins urbains et les délais de traitement des services.

---


