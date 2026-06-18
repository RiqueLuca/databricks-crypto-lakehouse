"""Contrato de dados em Python puro (sem dependência de Spark).

Mantém a lista ordenada de campos extraídos da API como fonte única da
verdade, consumível tanto pelo cliente HTTP (sem Spark) quanto pelos
schemas Spark da camada bronze.
"""
from __future__ import annotations

# Campos solicitados do endpoint /coins/markets (ordem = ordem das colunas bronze).
API_FIELDS: list[str] = [
    "id",
    "symbol",
    "name",
    "current_price",
    "market_cap",
    "market_cap_rank",
    "total_volume",
    "high_24h",
    "low_24h",
    "price_change_percentage_24h",
    "circulating_supply",
    "total_supply",
    "ath",
    "ath_change_percentage",
    "last_updated",
]
