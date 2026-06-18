"""Fábrica de SparkSession compatível com Databricks e execução local.

No Databricks a sessão já existe (``spark`` global). Localmente, criamos uma
sessão com Delta Lake habilitado para testes e desenvolvimento offline.
"""
from __future__ import annotations

import os

from pyspark.sql import SparkSession


def get_spark(app_name: str = "crypto-lakehouse", local: bool | None = None) -> SparkSession:
    """Retorna uma SparkSession ativa.

    Args:
        app_name: nome da aplicação Spark.
        local: força modo local. Se None, detecta automaticamente
            (Databricks expõe a variável de ambiente ``DATABRICKS_RUNTIME_VERSION``).
    """
    if local is None:
        local = "DATABRICKS_RUNTIME_VERSION" not in os.environ

    builder = SparkSession.builder.appName(app_name)

    if local:
        # Configuração mínima p/ rodar Delta Lake fora do Databricks.
        builder = (
            builder.master("local[*]")
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config(
                "spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog",
            )
            .config("spark.sql.shuffle.partitions", "4")
            .config("spark.ui.showConsoleProgress", "false")
        )
        try:
            from delta import configure_spark_with_delta_pip  # type: ignore

            return configure_spark_with_delta_pip(builder).getOrCreate()
        except ImportError:
            # delta-spark não instalado: cai para Spark puro (testes sem Delta).
            return builder.getOrCreate()

    return builder.getOrCreate()
