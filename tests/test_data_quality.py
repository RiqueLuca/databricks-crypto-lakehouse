"""Testes do framework de qualidade de dados."""
from __future__ import annotations

import pytest

from src.bronze.bronze_ingest import build_bronze_df
from src.quality.data_quality import (
    DataQualityError,
    check_duplicates,
    check_nulls,
    check_schema,
    run_quality_suite,
)
from src.silver.silver_transform import transform_silver
from src.utils.schemas import SILVER_SCHEMA


def _silver(spark, records):
    bronze = build_bronze_df(spark, records, snapshot_date="2026-06-17", run_id="t")
    return transform_silver(bronze)


def test_check_schema_passes_for_valid_silver(spark, sample_api_records):
    result = check_schema(_silver(spark, sample_api_records), SILVER_SCHEMA)
    assert result.passed, result.details


def test_check_nulls_detects_missing_key(spark, sample_api_records):
    sample_api_records[0]["id"] = None
    df = _silver(spark, sample_api_records)
    result = check_nulls(df, ["coin_id"])
    assert not result.passed
    assert result.details["null_counts"]["coin_id"] == 1


def test_check_duplicates_flags_repeated_key(spark, sample_api_records):
    df = _silver(spark, sample_api_records)
    dup = df.unionByName(df)  # duplica tudo
    result = check_duplicates(dup, ["coin_id", "snapshot_date"])
    assert not result.passed
    assert result.details["duplicate_groups"] == 2


def test_run_suite_raises_on_failure_when_fail_fast(spark, sample_api_records):
    df = _silver(spark, sample_api_records).unionByName(_silver(spark, sample_api_records))
    with pytest.raises(DataQualityError):
        run_quality_suite(
            df,
            layer="silver",
            key_columns=["coin_id", "snapshot_date"],
            fail_fast=True,
        )


def test_run_suite_returns_results_when_not_fail_fast(spark, sample_api_records):
    df = _silver(spark, sample_api_records)
    results = run_quality_suite(
        df,
        layer="silver",
        expected_schema=SILVER_SCHEMA,
        non_null_columns=["coin_id"],
        key_columns=["coin_id", "snapshot_date"],
        fail_fast=False,
    )
    assert all(r.passed for r in results)
    assert len(results) == 3
