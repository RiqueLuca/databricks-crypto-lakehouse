# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Agregações Gold (camada de consumo)
# MAGIC Materializa as tabelas dimensionais e analíticas prontas para o Power BI:
# MAGIC `dim_coin`, `fact_market_daily`, `top_movers_daily`, `market_overview_daily`.

# COMMAND ----------

import os
import sys

repo_root = os.path.dirname(os.getcwd())
if repo_root not in sys.path:
    sys.path.insert(0, repo_root)

# COMMAND ----------

from src.gold.gold_aggregations import build_gold
from src.utils.config import fqn, load_config

config = load_config()

# COMMAND ----------

counts = build_gold(spark, config=config)
print(counts)

# COMMAND ----------

# MAGIC %md ### Otimização física (Z-ORDER) — acelera filtros do BI
for key in ("gold_daily_metrics", "gold_top_movers"):
    tbl = fqn(config, key)
    spark.sql(f"OPTIMIZE {tbl} ZORDER BY (coin_id)")

# COMMAND ----------

# MAGIC %md ### Amostra: visão geral do mercado por dia
display(spark.read.table(fqn(config, "gold_market_overview")).orderBy("snapshot_date", ascending=False))

# COMMAND ----------

# MAGIC %md ### Amostra: top movers do dia mais recente
display(
    spark.read.table(fqn(config, "gold_top_movers"))
    .orderBy("snapshot_date", ascending=False)
    .limit(20)
)
