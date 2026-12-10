-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Bloc 3 · Des CSV existants aux tables Delta
-- MAGIC Les deux flux Auto Loader surveillent le même volume avec un filtre de nom différent. Les schémas explicites respectent l’ordre des colonnes de chaque CSV. Les noms de tables préfixés par tp3_ isolent cet exercice des tables du Bloc 1 et de la première version du TP.

-- COMMAND ----------

-- Bronze : conserver les champs communs, le fichier d’origine et la valeur brute.
CREATE OR REFRESH STREAMING TABLE energy_catalog.bronze_energy.tp3_production_bronze AS
SELECT site_id, `timestamp` AS instant_brut, production_kwh, status,
       'solar' AS technologie, _metadata.file_name AS fichier_source
FROM STREAM read_files(
  '/Volumes/energy_catalog/landing_energy/raw_files',
  format => 'csv', header => true, fileNamePattern => 'solar_production.csv',
  schema => 'timestamp STRING, site_id STRING, panel_temp_c STRING, irradiance_w_m2 STRING, production_kwh STRING, status STRING'
)
UNION ALL
SELECT site_id, `timestamp` AS instant_brut, production_kwh, status,
       'wind' AS technologie, _metadata.file_name AS fichier_source
FROM STREAM read_files(
  '/Volumes/energy_catalog/landing_energy/raw_files',
  format => 'csv', header => true, fileNamePattern => 'wind_production.csv',
  schema => 'timestamp STRING, site_id STRING, wind_speed_ms STRING, wind_direction_deg STRING, production_kwh STRING, status STRING'
);

-- COMMAND ----------

-- Silver : conserver les productions numériques positives ou nulles au sens de zéro.
CREATE OR REFRESH STREAMING TABLE energy_catalog.silver_energy.tp3_production_silver (
  CONSTRAINT production_valide EXPECT (kwh IS NOT NULL AND kwh >= 0)
  ON VIOLATION DROP ROW
) AS SELECT site_id, technologie, fichier_source, status,
            TRY_CAST(instant_brut AS TIMESTAMP) AS instant,
            TRY_CAST(production_kwh AS DECIMAL(18,3)) AS kwh
FROM STREAM(energy_catalog.bronze_energy.tp3_production_bronze);

-- COMMAND ----------

-- Quarantaine : conserver la valeur d’origine des mesures exclues de Silver.
CREATE OR REFRESH STREAMING TABLE energy_catalog.silver_energy.tp3_quarantaine AS
SELECT * FROM STREAM(energy_catalog.bronze_energy.tp3_production_bronze)
WHERE TRY_CAST(production_kwh AS DECIMAL(18,3)) IS NULL
   OR TRY_CAST(production_kwh AS DECIMAL(18,3)) < 0;

-- COMMAND ----------

-- Gold : agréger par site puis ajouter le nom et la région du référentiel.
CREATE OR REFRESH MATERIALIZED VIEW energy_catalog.gold_energy.tp3_production_gold AS
WITH totaux AS (
  SELECT site_id, technologie, COUNT(*) AS nb_mesures, SUM(kwh) AS total_kwh
  FROM energy_catalog.silver_energy.tp3_production_silver GROUP BY site_id, technologie
), sites AS (
  SELECT site_id, site_name, region
  FROM read_files('/Volumes/energy_catalog/landing_energy/raw_files/sites.csv',
    format => 'csv', header => true,
    schema => 'site_id STRING, site_name STRING, technology STRING, region STRING, capacity_mw STRING, latitude STRING, longitude STRING')
)
SELECT t.site_id, s.site_name, s.region, t.technologie, t.nb_mesures, t.total_kwh
FROM totaux AS t LEFT JOIN sites AS s ON t.site_id = s.site_id;
