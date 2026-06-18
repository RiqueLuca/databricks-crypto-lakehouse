"""Testes do cliente HTTP CoinGecko (sem rede real, via responses)."""
from __future__ import annotations

import pytest
import responses

from src.ingestion.coingecko_client import CoinGeckoClient, CoinGeckoError
from src.utils.contracts import API_FIELDS


def make_client(**kw) -> CoinGeckoClient:
    defaults = dict(
        base_url="https://api.coingecko.com/api/v3",
        endpoint="/coins/markets",
        max_retries=3,
        backoff_base=0,  # sem espera real nos testes
    )
    defaults.update(kw)
    return CoinGeckoClient(**defaults)


@responses.activate
def test_fetch_markets_success(sample_api_records):
    responses.add(
        responses.GET,
        "https://api.coingecko.com/api/v3/coins/markets",
        json=sample_api_records,
        status=200,
    )
    client = make_client()
    data = client.fetch_markets({"vs_currency": "usd"})
    assert len(data) == 2
    assert data[0]["id"] == "bitcoin"


@responses.activate
def test_fetch_markets_retries_on_429_then_succeeds(sample_api_records):
    url = "https://api.coingecko.com/api/v3/coins/markets"
    responses.add(responses.GET, url, status=429)
    responses.add(responses.GET, url, json=sample_api_records, status=200)
    client = make_client()
    data = client.fetch_markets({"vs_currency": "usd"})
    assert len(data) == 2
    assert len(responses.calls) == 2  # 1 falha + 1 sucesso


@responses.activate
def test_fetch_markets_raises_after_max_retries():
    responses.add(
        responses.GET,
        "https://api.coingecko.com/api/v3/coins/markets",
        status=500,
    )
    client = make_client(max_retries=2)
    with pytest.raises(CoinGeckoError):
        client.fetch_markets({"vs_currency": "usd"})


def test_select_fields_projects_contract(sample_api_records):
    # Adiciona campo extra que não deve vazar.
    sample_api_records[0]["roi"] = {"times": 1}
    projected = CoinGeckoClient.select_fields(sample_api_records)
    assert set(projected[0].keys()) == set(API_FIELDS)
    assert "roi" not in projected[0]


def test_select_fields_fills_missing_with_none():
    projected = CoinGeckoClient.select_fields([{"id": "solana"}])
    assert projected[0]["id"] == "solana"
    assert projected[0]["market_cap"] is None
