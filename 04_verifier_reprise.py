# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Bloc 3 · Observer une seconde exécution
# MAGIC Après une nouvelle mise à jour du même pipeline, comparer les chiffres avec la sortie du notebook 03. Tant que les mêmes fichiers sont présents et que le pipeline garde sa progression, les comptes Bronze et Silver doivent rester stables.

# COMMAND ----------

display(spark.sql("""
    SELECT 'Bronze' AS couche, COUNT(*) AS lignes FROM energy_catalog.bronze_energy.tp3_production_bronze
    UNION ALL
    SELECT 'Silver', COUNT(*) FROM energy_catalog.silver_energy.tp3_production_silver
    UNION ALL
    SELECT 'Quarantaine', COUNT(*) FROM energy_catalog.silver_energy.tp3_quarantaine
    ORDER BY couche
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC Dans **Jobs & Pipelines**, ouvrir l’historique des mises à jour et comparer les deux exécutions. Ouvrir la table Silver et la règle **production_valide** pour examiner la qualité du flux. En mode déclenché, chaque mise à jour traite les entrées disponibles puis se termine.