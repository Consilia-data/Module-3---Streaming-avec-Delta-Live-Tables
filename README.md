    # Module 3 — Traitement en streaming avec Lakeflow Spark Declarative Pipelines (DLT)



Dans ce TP, vous construisez **SolarWind**, un pipeline de streaming avec **Lakeflow Spark Declarative Pipelines** (anciennement **Delta Live Tables**, ou **DLT**). À partir des fichiers du Bloc 1, vous réunissez les relevés solaires et éoliens, isolez les mesures invalides et calculez la production totale de chaque site.

Le TP se déroule en **deux exécutions**. La première charge les fichiers et construit les tables. La seconde permet de vérifier que le pipeline reprend sa progression sans dupliquer les mesures déjà traitées.

## Données sources

Le pipeline lit les trois CSV déjà présents dans le volume Unity Catalog :

`/Volumes/energy_catalog/landing_energy/raw_files`

| Fichier | Utilisation |
|---|---|
| `solar_production.csv` | Mesures de production des sites solaires |
| `wind_production.csv` | Mesures de production des sites éoliens |
| `sites.csv` | Référentiel utilisé pour ajouter le nom et la région de chaque site |

## Architecture du pipeline

```mermaid
flowchart TD
    S["solar_production.csv"] -->|Auto Loader| B["Bronze · Mesures brutes"]
    W["wind_production.csv"] -->|Auto Loader| B
    B -->|"kWh numérique ≥ 0"| V["Silver · Mesures valides"]
    B -->|"kWh absent, illisible ou négatif"| Q["Quarantaine"]
    V --> G["Gold · Production totale par site"]
    R["sites.csv"] -->|Nom et région| G
```

Une production de **0 kWh** est valide, par exemple pour un panneau solaire pendant la nuit. La règle `production_valide` écarte de Silver les productions négatives, absentes ou impossibles à convertir en nombre. Une branche distincte du pipeline conserve ces lignes en quarantaine avec leur valeur d’origine et leur fichier source.

## Fichiers du dépôt

| Ordre | Fichier | Où l’exécuter | Rôle |
|---|---|---|---|
| 01 | [01_lire_sources.py](./01_lire_sources.py) | Notebook Python | Afficher un échantillon et le nombre réel de lignes de chaque CSV. |
| 02 | [02_pipeline_solarwind.sql](./02_pipeline_solarwind.sql) | Pipeline ETL Lakeflow | Définir les tables de streaming Bronze, Silver et quarantaine, ainsi que la vue matérialisée Gold. |
| 03 | [03_lire_resultats.py](./03_lire_resultats.py) | Notebook Python | Comparer les compteurs, examiner les rejets et consulter la production par site. |
| 04 | [04_verifier_reprise.py](./04_verifier_reprise.py) | Notebook Python | Relire les compteurs après la deuxième exécution du pipeline. |

## Exécuter le TP dans Databricks

### 1. Vérifier les sources

Depuis **Workspace**, ouvrez le dépôt dans un **Git folder** ou importez les quatre fichiers. Exécutez `01_lire_sources.py` sur un compute Python compatible Unity Catalog. Les compteurs correspondent aux fichiers présents dans votre volume.

### 2. Configurer le pipeline

Dans **Jobs & Pipelines**, créez un **ETL pipeline** avec les paramètres suivants :

| Paramètre | Valeur |
|---|---|
| Mode d’exécution | `Triggered` |
| Catalogue par défaut | `energy_catalog` |
| Schéma par défaut | `bronze_energy` |
| Publication | Unity Catalog, mode de publication par défaut |
| Source du pipeline | `02_pipeline_solarwind.sql` uniquement |

Dans l’éditeur du pipeline, créez un fichier **SQL** sous `transformations/` et collez-y le contenu de `02_pipeline_solarwind.sql`. Les notebooks Python 01, 03 et 04 s’exécutent séparément dans le Workspace.

L’identité d’exécution doit pouvoir lire le volume, créer des tables dans `bronze_energy` et `silver_energy`, et créer une vue matérialisée dans `gold_energy`. Avec un compute de pipeline classique, sélectionnez l’édition **Advanced** pour utiliser les règles de qualité (*expectations*).

### 3. Lancer le pipeline et lire les résultats

Cliquez sur **Run pipeline**. Une fois la mise à jour terminée, ouvrez **Pipeline graph** pour suivre les dépendances, puis exécutez `03_lire_resultats.py`.

| Couche | Objet créé dans Unity Catalog |
|---|---|
| Bronze | `energy_catalog.bronze_energy.tp3_production_bronze` |
| Silver | `energy_catalog.silver_energy.tp3_production_silver` |
| Quarantaine | `energy_catalog.silver_energy.tp3_quarantaine` |
| Gold | `energy_catalog.gold_energy.tp3_production_gold` |

**Contrôle qualité attendu :** le nombre de lignes Bronze doit être égal au nombre de lignes Silver **plus** le nombre de lignes en quarantaine. Si toutes les productions sont valides, la quarantaine est vide.

### 4. Vérifier la reprise

Notez les compteurs affichés par le notebook 03. Relancez **le même pipeline** avec **Run pipeline**, en mise à jour normale, puis exécutez `04_verifier_reprise.py`. Avec les mêmes fichiers et les mêmes checkpoints, les compteurs Bronze, Silver et quarantaine doivent rester stables.

## Consulter la production par site

Exécutez cette requête dans une cellule SQL ou dans l’éditeur Databricks SQL :

```sql
SELECT
    site_name,
    region,
    technologie,
    nb_mesures,
    total_kwh
FROM energy_catalog.gold_energy.tp3_production_gold
ORDER BY total_kwh DESC;
```

Le résultat classe les sites par production cumulée en kWh et indique le nombre de mesures valides ayant contribué à chaque total.