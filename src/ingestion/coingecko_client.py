"""Cliente HTTP para a API pública do CoinGecko.

Responsável apenas por buscar dados — não conhece Spark nem Delta.
Isso mantém a ingestão testável de forma unitária (sem cluster).

Endpoint: GET /coins/markets
Docs: https://docs.coingecko.com/reference/coins-markets
"""
from __future__ import annotations

import time
from typing import Any

import requests

from src.utils.contracts import API_FIELDS
from src.utils.logger import get_logger

logger = get_logger(__name__)


class CoinGeckoError(RuntimeError):
    """Erro irrecuperável ao consultar a API CoinGecko."""


class CoinGeckoClient:
    """Cliente fino com retry + backoff exponencial e rate-limit awareness."""

    def __init__(
        self,
        base_url: str,
        endpoint: str,
        timeout: int = 30,
        max_retries: int = 5,
        backoff_base: int = 2,
        api_key: str | None = None,
        session: requests.Session | None = None,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.endpoint = endpoint
        self.timeout = timeout
        self.max_retries = max_retries
        self.backoff_base = backoff_base
        self.api_key = api_key
        self.session = session or requests.Session()

    @property
    def url(self) -> str:
        return f"{self.base_url}{self.endpoint}"

    def _headers(self) -> dict[str, str]:
        headers = {"accept": "application/json"}
        if self.api_key:
            # Header do plano Pro/Demo. Inofensivo se vazio no free tier.
            headers["x-cg-demo-api-key"] = self.api_key
        return headers

    def fetch_markets(self, params: dict[str, Any]) -> list[dict[str, Any]]:
        """Busca a lista de mercados (1 página). Retorna lista de dicts crus.

        Levanta ``CoinGeckoError`` após esgotar as tentativas.
        """
        last_exc: Exception | None = None
        for attempt in range(1, self.max_retries + 1):
            try:
                resp = self.session.get(
                    self.url,
                    params=params,
                    headers=self._headers(),
                    timeout=self.timeout,
                )
                # 429 = rate limit; 5xx = instabilidade -> vale retry.
                if resp.status_code == 429 or resp.status_code >= 500:
                    raise requests.HTTPError(f"status {resp.status_code}", response=resp)
                resp.raise_for_status()
                data = resp.json()
                if not isinstance(data, list):
                    raise CoinGeckoError(f"payload inesperado (esperava lista): {type(data)}")
                logger.info(
                    "fetch_markets ok",
                    extra={"context": {"attempt": attempt, "records": len(data)}},
                )
                return data
            except (requests.RequestException, ValueError) as exc:  # ValueError = JSON inválido
                last_exc = exc
                wait = self.backoff_base ** attempt
                logger.warning(
                    "falha ao buscar mercados, aplicando backoff",
                    extra={"context": {"attempt": attempt, "wait_s": wait, "error": str(exc)}},
                )
                if attempt < self.max_retries:
                    time.sleep(wait)
        raise CoinGeckoError(f"falha após {self.max_retries} tentativas") from last_exc

    @staticmethod
    def select_fields(records: list[dict[str, Any]]) -> list[dict[str, Any]]:
        """Projeta apenas os campos do contrato (API_FIELDS).

        Garante que colunas extras da API não vazem para a camada bronze e que
        campos ausentes virem ``None`` (schema estável).
        """
        return [{field: rec.get(field) for field in API_FIELDS} for rec in records]
