"""Schemas explícitos do Spark para cada camada do Medallion.

Definir o schema explicitamente (em vez de ``inferSchema``) garante:
  * tipagem determinística entre execuções;
  * contrato de dados versionável;
  * falha rápida quando a API muda o payload.
"""
from __future__ import annotations

from pyspark.sql.types import (
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from src.utils.contracts import API_FIELDS  # re-exportado p/ compatibilidade

__all__ = ["BRONZE_SCHEMA", "SILVER_SCHEMA", "API_FIELDS"]

# ------------------------------------------------------------------
# BRONZE: reflete exatamente os campos solicitados da API CoinGecko.
# Tudo permanece nullable=True — a camada bronze não rejeita dados.
# ------------------------------------------------------------------
BRONZE_SCHEMA = StructType(
    [
        StructField("id", StringType(), True),
        StructField("symbol", StringType(), True),
        StructField("name", StringType(), True),
        StructField("current_price", DoubleType(), True),
        StructField("market_cap", LongType(), True),
        StructField("market_cap_rank", LongType(), True),
        StructField("total_volume", LongType(), True),
        StructField("high_24h", DoubleType(), True),
        StructField("low_24h", DoubleType(), True),
        StructField("price_change_percentage_24h", DoubleType(), True),
        StructField("circulating_supply", DoubleType(), True),
        StructField("total_supply", DoubleType(), True),
        StructField("ath", DoubleType(), True),
        StructField("ath_change_percentage", DoubleType(), True),
        StructField("last_updated", StringType(), True),  # ISO string crua
    ]
)

# ------------------------------------------------------------------
# SILVER: tipos finais após limpeza/conformação.
# ------------------------------------------------------------------
SILVER_SCHEMA = StructType(
    [
        StructField("coin_id", StringType(), False),
        StructField("symbol", StringType(), True),
        StructField("name", StringType(), True),
        StructField("current_price_usd", DoubleType(), True),
        StructField("market_cap_usd", LongType(), True),
        StructField("market_cap_rank", LongType(), True),
        StructField("total_volume_usd", LongType(), True),
        StructField("high_24h_usd", DoubleType(), True),
        StructField("low_24h_usd", DoubleType(), True),
        StructField("price_change_pct_24h", DoubleType(), True),
        StructField("circulating_supply", DoubleType(), True),
        StructField("total_supply", DoubleType(), True),
        StructField("ath_usd", DoubleType(), True),
        StructField("ath_change_pct", DoubleType(), True),
        StructField("last_updated_ts", TimestampType(), True),
        StructField("snapshot_date", StringType(), False),  # partição (YYYY-MM-DD)
    ]
)
