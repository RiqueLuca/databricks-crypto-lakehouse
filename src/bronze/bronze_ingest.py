"""Camada BRONZE — ingestão append-only do payload cru da CoinGecko.

Princípios:
  * Bronze guarda o dado o mais próximo possível da origem.
  * Nada é descartado; adicionamos apenas metadados de auditoria
    (data do snapshot, timestamp de ingestão, fonte).
  * Append-only -> permite reconstrução histórica e time travel do Delta.
"""
from __future__ import annotations

import uuid
from datetime import date, datetime, timezone

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.ingestion.coingecko_client import CoinGeckoClient
from src.utils.config import fqn, load_config
from src.utils.logger import get_logger, log_metrics
from src.utils.schemas import BRONZE_SCHEMA

logger = get_logger(__name__)


def build_bronze_df(
    spark: SparkSession,
    records: list[dict],
    snapshot_date: str,
    run_id: str,
) -> DataFrame:
    """Constrói o DataFrame bronze a partir dos registros crus + metadados."""
    df = spark.createDataFrame(records, schema=BRONZE_SCHEMA)
    return (
        df.withColumn("snapshot_date", F.lit(snapshot_date))
        .withColumn("ingestion_timestamp", F.lit(datetime.now(timezone.utc)).cast("timestamp"))
        .withColumn("source", F.lit("coingecko/coins/markets"))
        .withColumn("run_id", F.lit(run_id))
    )


def ingest_bronze(
    spark: SparkSession,
    config: dict | None = None,
    snapshot_date: str | None = None,
    client: CoinGeckoClient | None = None,
) -> str:
    """Executa a ingestão bronze de ponta a ponta e grava na tabela Delta.

    Returns:
        run_id desta execução (para correlação de logs).
    """
    config = config or load_config()
    snapshot_date = snapshot_date or date.today().isoformat()
    run_id = str(uuid.uuid4())

    api_cfg = config["api"]
    client = client or CoinGeckoClient(
        base_url=api_cfg["base_url"],
        endpoint=api_cfg["endpoint"],
        timeout=api_cfg["request_timeout_seconds"],
        max_retries=api_cfg["max_retries"],
        backoff_base=api_cfg["backoff_base_seconds"],
    )

    raw = client.fetch_markets(api_cfg["params"])
    records = client.select_fields(raw)

    df = build_bronze_df(spark, records, snapshot_date, run_id)

    target = fqn(config, "bronze_markets")
    (
        df.write.format("delta")
        .mode("append")
        .partitionBy("snapshot_date")
        .option("mergeSchema", "true")
        .saveAsTable(target)
    )

    log_metrics(
        logger,
        "bronze_ingest",
        run_id=run_id,
        snapshot_date=snapshot_date,
        rows=df.count(),
        target=target,
    )
    return run_id
