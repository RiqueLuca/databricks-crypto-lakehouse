"""Camada GOLD — modelagem dimensional e agregações prontas p/ BI.

Gera quatro artefatos consumíveis diretamente pelo Power BI:

  1. dim_coin              -> dimensão de moedas (SCD-1, atributos atuais).
  2. fact_market_daily     -> fato diário com métricas + colunas derivadas.
  3. top_movers_daily      -> maiores altas/baixas por dia (ranqueado).
  4. market_overview_daily -> KPIs agregados do mercado por dia.

Todas as funções de transformação são puras (recebem/retornam DataFrame),
o que permite testá-las sem cluster.
"""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from src.utils.config import fqn, load_config
from src.utils.logger import get_logger, log_metrics

logger = get_logger(__name__)


def build_dim_coin(silver_df: DataFrame) -> DataFrame:
    """Dimensão de moedas com os atributos mais recentes (SCD tipo 1)."""
    window = Window.partitionBy("coin_id").orderBy(F.col("snapshot_date").desc())
    return (
        silver_df.withColumn("_rn", F.row_number().over(window))
        .filter(F.col("_rn") == 1)
        .select(
            "coin_id",
            "symbol",
            "name",
            F.col("market_cap_rank").alias("current_market_cap_rank"),
        )
    )


def build_fact_market_daily(silver_df: DataFrame) -> DataFrame:
    """Fato diário com métricas e colunas derivadas úteis em dashboards."""
    return silver_df.select(
        "coin_id",
        "symbol",
        "snapshot_date",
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
    ).withColumn(
        # Amplitude intradiária relativa (volatilidade aproximada do dia).
        "intraday_range_pct",
        F.when(
            F.col("low_24h_usd") > 0,
            (F.col("high_24h_usd") - F.col("low_24h_usd")) / F.col("low_24h_usd") * 100,
        ),
    ).withColumn(
        # Razão volume/market cap: liquidez relativa.
        "volume_to_marketcap",
        F.when(F.col("market_cap_usd") > 0, F.col("total_volume_usd") / F.col("market_cap_usd")),
    ).withColumn(
        # Quão distante do topo histórico (0% = na máxima).
        "distance_from_ath_pct",
        F.col("ath_change_pct"),
    )


def build_top_movers(fact_df: DataFrame, top_n: int = 10) -> DataFrame:
    """Top N altas e baixas de preço por dia (entre as 100 maiores por mcap)."""
    asc = Window.partitionBy("snapshot_date").orderBy(F.col("price_change_pct_24h").asc())
    desc = Window.partitionBy("snapshot_date").orderBy(F.col("price_change_pct_24h").desc())

    gainers = (
        fact_df.withColumn("rank", F.row_number().over(desc))
        .filter(F.col("rank") <= top_n)
        .withColumn("mover_type", F.lit("gainer"))
    )
    losers = (
        fact_df.withColumn("rank", F.row_number().over(asc))
        .filter(F.col("rank") <= top_n)
        .withColumn("mover_type", F.lit("loser"))
    )
    cols = ["snapshot_date", "mover_type", "rank", "coin_id", "symbol",
            "current_price_usd", "price_change_pct_24h", "total_volume_usd"]
    return gainers.select(*cols).unionByName(losers.select(*cols))


def build_market_overview(fact_df: DataFrame) -> DataFrame:
    """KPIs do mercado por dia (cap total, volume, % média, contagem)."""
    return (
        fact_df.groupBy("snapshot_date")
        .agg(
            F.countDistinct("coin_id").alias("coins_tracked"),
            F.sum("market_cap_usd").alias("total_market_cap_usd"),
            F.sum("total_volume_usd").alias("total_volume_usd"),
            F.avg("price_change_pct_24h").alias("avg_price_change_pct_24h"),
            F.expr("percentile_approx(price_change_pct_24h, 0.5)").alias("median_price_change_pct_24h"),
            F.max("market_cap_usd").alias("largest_coin_market_cap_usd"),
        )
        .orderBy("snapshot_date")
    )


def _overwrite(df: DataFrame, table: str, partition: str | None = None) -> None:
    writer = df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
    if partition:
        writer = writer.partitionBy(partition)
    writer.saveAsTable(table)


def build_gold(spark: SparkSession, config: dict | None = None) -> dict[str, int]:
    """Materializa todas as tabelas gold a partir da silver. Full refresh."""
    config = config or load_config()
    silver_df = spark.read.table(fqn(config, "silver_markets"))

    dim = build_dim_coin(silver_df)
    fact = build_fact_market_daily(silver_df)
    movers = build_top_movers(fact)
    overview = build_market_overview(fact)

    _overwrite(dim, fqn(config, "gold_dim_coin"))
    _overwrite(fact, fqn(config, "gold_daily_metrics"), partition="snapshot_date")
    _overwrite(movers, fqn(config, "gold_top_movers"), partition="snapshot_date")
    _overwrite(overview, fqn(config, "gold_market_overview"))

    counts = {
        "dim_coin": dim.count(),
        "fact_market_daily": fact.count(),
        "top_movers_daily": movers.count(),
        "market_overview_daily": overview.count(),
    }
    log_metrics(logger, "gold_build", **counts)
    return counts
