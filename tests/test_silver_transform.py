"""Testes da transformação silver (função pura sobre DataFrame)."""
from __future__ import annotations

from datetime import datetime

from src.bronze.bronze_ingest import build_bronze_df
from src.silver.silver_transform import transform_silver


def _bronze(spark, records, snapshot="2026-06-17"):
    return build_bronze_df(spark, records, snapshot_date=snapshot, run_id="test-run")


def test_transform_renames_and_types(spark, sample_api_records):
    bronze = _bronze(spark, sample_api_records)
    silver = transform_silver(bronze)
    cols = set(silver.columns)
    assert "current_price_usd" in cols
    assert "coin_id" in cols
    assert "last_updated_ts" in cols
    assert "id" not in cols  # renomeado p/ coin_id

    btc = silver.filter(silver.coin_id == "bitcoin").collect()[0]
    assert btc["symbol"] == "BTC"  # uppercase
    assert isinstance(btc["last_updated_ts"], datetime)


def test_transform_deduplicates_by_coin_and_date(spark, sample_api_records):
    # Duplica o bitcoin no mesmo snapshot -> deve sobrar 1.
    dup = sample_api_records + [sample_api_records[0]]
    bronze = _bronze(spark, dup)
    silver = transform_silver(bronze)
    btc_count = silver.filter(silver.coin_id == "bitcoin").count()
    assert btc_count == 1
    assert silver.count() == 2  # bitcoin + ethereum


def test_transform_trims_symbol_whitespace(spark, sample_api_records):
    sample_api_records[0]["symbol"] = "  btc  "
    bronze = _bronze(spark, sample_api_records)
    silver = transform_silver(bronze)
    btc = silver.filter(silver.coin_id == "bitcoin").collect()[0]
    assert btc["symbol"] == "BTC"
