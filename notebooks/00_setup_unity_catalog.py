# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Setup do Unity Catalog
# MAGIC Cria o **catalog**, os **schemas** (bronze/silver/gold) e um **Volume**
# MAGIC gerenciado para a área de landing. Execute uma única vez por workspace.
# MAGIC
# MAGIC > Requer permissão `CREATE CATALOG` no metastore (ou ajuste para usar um
# MAGIC > catalog já existente alterando o widget `catalog`).

# COMMAND ----------

dbutils.widgets.text("catalog", "crypto_lakehouse", "Catalog")
catalog = dbutils.widgets.get("catalog")

# COMMAND ----------

spark.sql(f"CREATE CATALOG IF NOT EXISTS {catalog}")
spark.sql(f"USE CATALOG {catalog}")

for schema in ("bronze", "silver", "gold"):
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}")

# Volume gerenciado p/ guardar payloads JSON crus (auditoria/reprocessamento).
spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.bronze.landing")

# COMMAND ----------

display(spark.sql(f"SHOW SCHEMAS IN {catalog}"))

# COMMAND ----------

# MAGIC %md
# MAGIC ✅ Estrutura criada. Próximo passo: `01_bronze_ingestion`.
