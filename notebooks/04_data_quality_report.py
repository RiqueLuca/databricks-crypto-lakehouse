# Databricks notebook source
# MAGIC %md
# MAGIC # 04 · Relatório de Qualidade de Dados
# MAGIC Executa a suíte de qualidade em modo **não-bloqueante** sobre as camadas
# MAGIC silver e gold e exibe um resumo. Útil para monitoramento/observabilidade
# MAGIC (pode ser agendado separadamente do pipeline principal).

# COMMAND ----------

import os
import sys

repo_root = os.path.dirname(os.getcwd())
if repo_root not in sys.path:
    sys.path.insert(0, repo_root)

# COMMAND ----------

from src.quality.data_quality import run_quality_suite
from src.utils.config import fqn, load_config
from src.utils.schemas import SILVER_SCHEMA

config = load_config()

# COMMAND ----------

# MAGIC %md ### Silver
silver_df = spark.read.table(fqn(config, "silver_markets"))
silver_results = run_quality_suite(
    silver_df,
    layer="silver",
    expected_schema=SILVER_SCHEMA,
    non_null_columns=["coin_id", "snapshot_date", "current_price_usd"],
    key_columns=["coin_id", "snapshot_date"],
    fail_fast=False,
)

# COMMAND ----------

# MAGIC %md ### Gold (fato diário)
fact_df = spark.read.table(fqn(config, "gold_daily_metrics"))
gold_results = run_quality_suite(
    fact_df,
    layer="gold.fact_market_daily",
    non_null_columns=["coin_id", "snapshot_date"],
    key_columns=["coin_id", "snapshot_date"],
    fail_fast=False,
)

# COMMAND ----------

# MAGIC %md ### Resumo consolidado
rows = [
    {"layer": "silver", "check": r.name, "passed": r.passed, "details": str(r.details)}
    for r in silver_results
] + [
    {"layer": "gold", "check": r.name, "passed": r.passed, "details": str(r.details)}
    for r in gold_results
]
display(spark.createDataFrame(rows))
