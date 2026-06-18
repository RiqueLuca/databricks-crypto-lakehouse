"""Camada SILVER — limpeza, conformação de tipos e deduplicação.

Transformações:
  * Renomeia colunas para um padrão de negócio claro (sufixo _usd etc.).
  * Converte ``last_updated`` (ISO string) em timestamp real.
  * Normaliza ``symbol`` para maiúsculas e ``coin_id`` sem espaços.
  * Remove duplicatas por (coin_id, snapshot_date), mantendo o registro
    mais recente por ``ingestion_timestamp``.
  * Faz UPSERT idempotente (MERGE) na tabela silver -> reprocessável.
"""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from src.utils.config import fqn, load_config
from src.utils.logger import get_logger, log_metrics

logger = get_logger(__name__)


def transform_silver(bronze_df: DataFrame) -> DataFrame:
    """Aplica limpeza/conformação ao DataFrame bronze. Função pura (testável)."""
    renamed = (
        bronze_df.withColumn("coin_id", F.trim(F.col("id")))
        .withColumn("symbol", F.upper(F.trim(F.col("symbol"))))
        .withColumn("name", F.trim(F.col("name")))
        .withColumnRenamed("current_price", "current_price_usd")
        .withColumnRenamed("market_cap", "market_cap_usd")
        .withColumnRenamed("total_volume", "total_volume_usd")
        .withColumnRenamed("high_24h", "high_24h_usd")
        .withColumnRenamed("low_24h", "low_24h_usd")
        .withColumnRenamed("price_change_percentage_24h", "price_change_pct_24h")
        .withColumnRenamed("ath", "ath_usd")
        .withColumnRenamed("ath_change_percentage", "ath_change_pct")
        .withColumn("last_updated_ts", F.to_timestamp("last_updated"))
    )

    # Dedup: 1 registro por moeda por dia (o mais recentemente ingerido vence).
    window = Window.partitionBy("coin_id", "snapshot_date").orderBy(
        F.col("ingestion_timestamp").desc()
    )
    deduped = (
        renamed.withColumn("_rn", F.row_number().over(window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )

    return deduped.select(
        "coin_id",
        "symbol",
        "name",
        "current_price_usd",
        "market_cap_usd",
        "market_cap_rank",
        "total_volume_usd",
        "high_24h_usd",
        "low_24h_usd",
        "price_change_pct_24h",
        "circulating_supply",
        "total_supply",
        "ath_usd",
        "ath_change_pct",
        "last_updated_ts",
        "snapshot_date",
    )


def build_silver(
    spark: SparkSession,
    config: dict | None = None,
    snapshot_date: str | None = None,
) -> int:
    """Lê bronze (do snapshot), transforma e faz MERGE na silver.

    Returns:
        Número de linhas processadas para o snapshot.
    """
    from delta.tables import DeltaTable  # import local: só existe no runtime Delta

    config = config or load_config()
    bronze_tbl = fqn(config, "bronze_markets")
    silver_tbl = fqn(config, "silver_markets")

    bronze_df = spark.read.table(bronze_tbl)
    if snapshot_date:
        bronze_df = bronze_df.filter(F.col("snapshot_date") == snapshot_date)

    silver_df = transform_silver(bronze_df)
    rows = silver_df.count()

    if not spark.catalog.tableExists(silver_tbl):
        (
            silver_df.write.format("delta")
            .partitionBy("snapshot_date")
            .saveAsTable(silver_tbl)
        )
    else:
        target = DeltaTable.forName(spark, silver_tbl)
        (
            target.alias("t")
            .merge(
                silver_df.alias("s"),
                "t.coin_id = s.coin_id AND t.snapshot_date = s.snapshot_date",
            )
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )

    log_metrics(logger, "silver_build", snapshot_date=snapshot_date, rows=rows, target=silver_tbl)
    return rows
