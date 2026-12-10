# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Bloc 3 · Retrouver les fichiers du Bloc 1
# MAGIC Exécuter ce notebook sur un compute Python compatible Unity Catalog. Il lit les fichiers sur place et affiche leur contenu. Le nombre de lignes dépend de la version des fichiers.

# COMMAND ----------

volume = "/Volumes/energy_catalog/landing_energy/raw_files"
fichiers = ["sites.csv", "solar_production.csv", "wind_production.csv"]

for nom in fichiers:
    donnees = spark.read.option("header", True).csv(f"{volume}/{nom}")
    print(f"{nom} : {donnees.count():,} lignes")
    display(donnees.limit(3))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Passer au pipeline
# MAGIC Dans **Jobs & Pipelines**, créer un pipeline ETL en mode **Triggered**, avec pour catalogue cible **energy_catalog** et pour schéma par défaut **bronze_energy**. 
# MAGIC
# MAGIC - Utiliser un pipeline avec le mode de publication par défaut (Unity Catalog) et une édition prenant en charge les expectations.
# MAGIC
# MAGIC - Ajouter uniquement le notebook **02_pipeline_solarwind.sql** ou son code de transformation SQL. Lancer une mise à jour normale et attendre la fin. Les autres notebooks se lancent en interactif.