# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Ingestão Bronze (CoinGecko → Delta)
# MAGIC Consome `GET /coins/markets`, projeta o contrato de campos e grava
# MAGIC **append-only** em `bronze.coins_markets_raw`, particionado por `snapshot_date`.
# MAGIC
# MAGIC O código vive no pacote `src/` (versionado e testado). O notebook é só o
# MAGIC *entrypoint* de orquestração — padrão recomendado em produção.

# COMMAND ----------

# MAGIC %md ### Tornar o pacote `src/` importável
# MAGIC Em um Databricks Job com Git folders, a raiz do repo já entra no `sys.path`.
# MAGIC Em execução interativa, adicionamos manualmente.

# COMMAND ----------

import os
import sys

repo_root = os.path.dirname(os.getcwd())  # ajuste se necessário
if repo_root not in sys.path:
    sys.path.insert(0, repo_root)

# COMMAND ----------

dbutils.widgets.text("snapshot_date", "", "Snapshot date (YYYY-MM-DD, vazio=hoje)")
snapshot_date = dbutils.widgets.get("snapshot_date") or None

# COMMAND ----------

from src.bronze.bronze_ingest import ingest_bronze
from src.utils.config import fqn, load_config

config = load_config()

run_id = ingest_bronze(spark, config=config, snapshot_date=snapshot_date)
print("run_id:", run_id)

# COMMAND ----------

# MAGIC %md ### Conferência do snapshot ingerido
bronze_tbl = fqn(config, "bronze_markets")
display(
    spark.read.table(bronze_tbl)
    .groupBy("snapshot_date")
    .count()
    .orderBy("snapshot_date", ascending=False)
)
