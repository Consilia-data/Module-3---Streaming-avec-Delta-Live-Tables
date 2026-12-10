# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Bloc 3 · Lire les résultats après la mise à jour
# MAGIC Les compteurs affichent les valeurs réelles. Chaque mesure Bronze se retrouve soit en Silver, soit en quarantaine. Le référentiel sites sert à enrichir le résultat Gold.

# COMMAND ----------

bronze = spark.table("energy_catalog.bronze_energy.tp3_production_bronze")
silver = spark.table("energy_catalog.silver_energy.tp3_production_silver")
rejets = spark.table("energy_catalog.silver_energy.tp3_quarantaine")
gold = spark.table("energy_catalog.gold_energy.tp3_production_gold")

display(bronze.groupBy("fichier_source").count().orderBy("fichier_source"))
n_bronze, n_silver, n_rejets = bronze.count(), silver.count(), rejets.count()
print(f"Bronze : {n_bronze} | Silver : {n_silver} | Quarantaine : {n_rejets}")
print(f"Écart Bronze − (Silver + Quarantaine) : {n_bronze - n_silver - n_rejets}")
display(rejets.limit(10))
display(gold.orderBy("technologie", "site_id"))

# COMMAND ----------

# MAGIC %md
# MAGIC Une quarantaine vide signifie qu’aucune production n’a enfreint la règle. Une ligne à 0 kWh est valide.
# MAGIC Pour tester la reprise, noter les compteurs, relancer **le même pipeline en mise à jour normale**, puis revenir au notebook 04.