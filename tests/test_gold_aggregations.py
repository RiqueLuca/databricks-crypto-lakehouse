"""Testes das agregações gold."""
from __future__ import annotations

from src.bronze.bronze_ingest import build_bronze_df
from src.gold.gold_aggregations import (
    build_dim_coin,
    build_fact_market_daily,
    build_market_overview,
    build_top_movers,
)
from src.silver.silver_transform import transform_silver


def _silver(spark, records, snapshot="2026-06-17"):
    bronze = build_bronze_df(spark, records, snapshot_date=snapshot, run_id="t")
    return transform_silver(bronze)


def test_dim_coin_one_row_per_coin(spark, sample_api_records):
    s1 = _silver(spark, sample_api_records, "2026-06-16")
    s2 = _silver(spark, sample_api_records, "2026-06-17")
    dim = build_dim_coin(s1.unionByName(s2))
    assert dim.count() == 2  # bitcoin + ethereum, sem duplicar por data


def test_fact_has_derived_columns(spark, sample_api_records):
    fact = build_fact_market_daily(_silver(spark, sample_api_records))
    cols = set(fact.columns)
    assert {"intraday_range_pct", "volume_to_marketcap", "distance_from_ath_pct"} <= cols
    btc = fact.filter(fact.coin_id == "bitcoin").collect()[0]
    # (66000-64000)/64000*100 = 3.125
    assert round(btc["intraday_range_pct"], 3) == 3.125


def test_top_movers_separates_gainers_and_losers(spark, sample_api_records):
    fact = build_fact_market_daily(_silver(spark, sample_api_records))
    movers = build_top_movers(fact, top_n=10)
    types = {r["mover_type"] for r in movers.collect()}
    assert types == {"gainer", "loser"}
    top_gainer = movers.filter((movers.mover_type == "gainer") & (movers.rank == 1)).collect()[0]
    assert top_gainer["coin_id"] == "bitcoin"  # +1.5% vs -2.0%


def test_market_overview_aggregates_per_day(spark, sample_api_records):
    fact = build_fact_market_daily(_silver(spark, sample_api_records))
    overview = build_market_overview(fact)
    row = overview.collect()[0]
    assert row["coins_tracked"] == 2
    assert row["total_market_cap_usd"] == 1280000000000 + 420000000000
