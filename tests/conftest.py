"""Fixtures compartilhadas dos testes."""
from __future__ import annotations

import pytest


@pytest.fixture(scope="session")
def spark():
    """SparkSession local (com Delta se disponível), reutilizada na sessão."""
    # Import lazy: testes que não usam Spark rodam sem pyspark instalado.
    from src.utils.spark_session import get_spark

    session = get_spark(app_name="crypto-lakehouse-tests", local=True)
    yield session
    session.stop()


@pytest.fixture()
def sample_api_records() -> list[dict]:
    """Dois registros representativos da resposta /coins/markets."""
    return [
        {
            "id": "bitcoin",
            "symbol": "btc",
            "name": "Bitcoin",
            "current_price": 65000.0,
            "market_cap": 1280000000000,
            "market_cap_rank": 1,
            "total_volume": 35000000000,
            "high_24h": 66000.0,
            "low_24h": 64000.0,
            "price_change_percentage_24h": 1.5,
            "circulating_supply": 19700000.0,
            "total_supply": 21000000.0,
            "ath": 73000.0,
            "ath_change_percentage": -11.0,
            "last_updated": "2026-06-17T10:00:00.000Z",
        },
        {
            "id": "ethereum",
            "symbol": "eth",
            "name": "Ethereum",
            "current_price": 3500.0,
            "market_cap": 420000000000,
            "market_cap_rank": 2,
            "total_volume": 18000000000,
            "high_24h": 3600.0,
            "low_24h": 3400.0,
            "price_change_percentage_24h": -2.0,
            "circulating_supply": 120000000.0,
            "total_supply": None,
            "ath": 4800.0,
            "ath_change_percentage": -27.0,
            "last_updated": "2026-06-17T10:00:00.000Z",
        },
    ]
