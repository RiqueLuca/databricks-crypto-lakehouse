"""Carregamento da configuração YAML do projeto."""
from __future__ import annotations

import os
from functools import lru_cache
from pathlib import Path
from typing import Any

import yaml

_DEFAULT_CONFIG_PATH = Path(__file__).resolve().parents[2] / "config" / "config.yaml"


@lru_cache(maxsize=1)
def load_config(path: str | os.PathLike[str] | None = None) -> dict[str, Any]:
    """Lê e retorna o config.yaml como dicionário (cacheado)."""
    config_path = Path(path) if path else _DEFAULT_CONFIG_PATH
    with open(config_path, encoding="utf-8") as fh:
        return yaml.safe_load(fh)


def fqn(config: dict[str, Any], table_key: str) -> str:
    """Monta o nome totalmente qualificado (catalog.schema.table) de uma tabela.

    Ex.: fqn(cfg, "silver_markets") -> "crypto_lakehouse.silver.coins_markets"
    """
    catalog = config["unity_catalog"]["catalog"]
    table = config["tables"][table_key]  # já vem como "schema.table"
    return f"{catalog}.{table}"
