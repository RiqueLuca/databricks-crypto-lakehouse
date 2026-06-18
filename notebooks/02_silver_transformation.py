# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Transformação Silver
# MAGIC Limpa, conforma tipos, deduplica e faz **MERGE idempotente** em
# MAGIC `silver.coins_markets`. Em seguida roda a **suíte de qualidade**
# MAGIC (schema, nulos, duplicatas) — abortando o job se algo crítico falhar.

# COMMAND ----------

import os
import sys

repo_root = os.path.dirname(os.getcwd())
if repo_root not in sys.path:
    sys.path.insert(0, repo_root)

# COMMAND ----------

dbutils.widgets.text("snapshot_date", "", "Snapshot date (YYYY-MM-DD, vazio=todos)")
snapshot_date = dbutils.widgets.get("snapshot_date") or None

# COMMAND ----------

from src.quality.data_quality import run_quality_suite
from src.silver.silver_transform import build_silver
from src.utils.config import fqn, load_config
from src.utils.schemas import SILVER_SCHEMA

config = load_config()

# COMMAND ----------

rows = build_silver(spark, config=config, snapshot_date=snapshot_date)
print("linhas processadas:", rows)

# COMMAND ----------

# MAGIC %md ### Gate de qualidade
silver_df = spark.read.table(fqn(config, "silver_markets"))
if snapshot_date:
    silver_df = silver_df.filter(silver_df.snapshot_date == snapshot_date)

run_quality_suite(
    silver_df,
    layer="silver",
    expected_schema=SILVER_SCHEMA,
    non_null_columns=["coin_id", "snapshot_date"],
    key_columns=["coin_id", "snapshot_date"],
    fail_fast=True,
)
print("✅ qualidade OK")

# COMMAND ----------

display(silver_df.orderBy("market_cap_rank").limit(20))
