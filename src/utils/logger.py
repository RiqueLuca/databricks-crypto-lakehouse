"""Logging estruturado (JSON) para o pipeline.

Todos os módulos do lakehouse usam ``get_logger`` para emitir logs em JSON,
facilitando ingestão por ferramentas de observabilidade (Datadog, ELK,
Databricks system tables) e correlação por ``run_id``.
"""
from __future__ import annotations

import json
import logging
import sys
from datetime import datetime, timezone
from typing import Any


class JsonFormatter(logging.Formatter):
    """Formata cada registro de log como uma linha JSON."""

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        # Campos extras passados via logger.info("msg", extra={"context": {...}})
        if hasattr(record, "context") and isinstance(record.context, dict):
            payload.update(record.context)
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        return json.dumps(payload, ensure_ascii=False)


def get_logger(name: str, level: int = logging.INFO) -> logging.Logger:
    """Retorna um logger configurado com saída JSON em stdout.

    Idempotente: chamar várias vezes não duplica handlers.
    """
    logger = logging.getLogger(name)
    if not logger.handlers:
        handler = logging.StreamHandler(sys.stdout)
        handler.setFormatter(JsonFormatter())
        logger.addHandler(handler)
        logger.setLevel(level)
        logger.propagate = False
    return logger


def log_metrics(logger: logging.Logger, stage: str, **metrics: Any) -> None:
    """Helper para registrar métricas de uma etapa do pipeline.

    Exemplo:
        log_metrics(log, "bronze_ingest", rows=100, source="coingecko")
    """
    logger.info(
        f"[{stage}] métricas do pipeline",
        extra={"context": {"stage": stage, **metrics}},
    )
