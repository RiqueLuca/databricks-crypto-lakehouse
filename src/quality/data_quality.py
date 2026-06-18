"""Framework leve de qualidade de dados (sem dependências externas).

Implementa as validações exigidas:
  * schema validation  -> colunas e tipos esperados;
  * null checks        -> colunas obrigatórias sem nulos;
  * duplicate checks   -> unicidade de chave de negócio.

Cada checagem retorna um ``CheckResult``; ``run_quality_suite`` agrega tudo
em um relatório, emite logs estruturados e (opcionalmente) levanta exceção
no modo ``fail_fast`` para abortar o pipeline.
"""
from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass, field

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StructType

from src.utils.logger import get_logger

logger = get_logger(__name__)


class DataQualityError(RuntimeError):
    """Levantada quando uma checagem crítica falha em modo fail_fast."""


@dataclass
class CheckResult:
    name: str
    passed: bool
    details: dict = field(default_factory=dict)


def check_schema(df: DataFrame, expected: StructType) -> CheckResult:
    """Valida que o DataFrame contém todas as colunas esperadas com o tipo certo."""
    actual = {f.name: f.dataType.simpleString() for f in df.schema.fields}
    missing, mismatched = [], []
    for fld in expected.fields:
        if fld.name not in actual:
            missing.append(fld.name)
        elif actual[fld.name] != fld.dataType.simpleString():
            mismatched.append(
                {"column": fld.name, "expected": fld.dataType.simpleString(), "actual": actual[fld.name]}
            )
    passed = not missing and not mismatched
    return CheckResult("schema_validation", passed, {"missing": missing, "mismatched": mismatched})


def check_nulls(df: DataFrame, columns: Iterable[str]) -> CheckResult:
    """Garante ausência de nulos nas colunas obrigatórias."""
    columns = list(columns)
    if not columns:
        return CheckResult("null_check", True, {"columns": []})
    agg = df.select(
        [F.sum(F.col(c).isNull().cast("int")).alias(c) for c in columns]
    ).collect()[0].asDict()
    offenders = {c: int(n) for c, n in agg.items() if n and n > 0}
    return CheckResult("null_check", not offenders, {"null_counts": offenders})


def check_duplicates(df: DataFrame, key_columns: Iterable[str]) -> CheckResult:
    """Garante unicidade da chave de negócio (sem duplicatas)."""
    key_columns = list(key_columns)
    dup_count = (
        df.groupBy(*key_columns).count().filter(F.col("count") > 1).count()
    )
    return CheckResult(
        "duplicate_check", dup_count == 0, {"key": key_columns, "duplicate_groups": int(dup_count)}
    )


def run_quality_suite(
    df: DataFrame,
    *,
    layer: str,
    expected_schema: StructType | None = None,
    non_null_columns: Iterable[str] = (),
    key_columns: Iterable[str] = (),
    fail_fast: bool = True,
) -> list[CheckResult]:
    """Roda a suíte completa, loga o resultado e (opcional) aborta se falhar."""
    results: list[CheckResult] = []
    if expected_schema is not None:
        results.append(check_schema(df, expected_schema))
    if non_null_columns:
        results.append(check_nulls(df, non_null_columns))
    if key_columns:
        results.append(check_duplicates(df, key_columns))

    for r in results:
        log_fn = logger.info if r.passed else logger.error
        log_fn(
            f"DQ [{layer}] {r.name}: {'PASSOU' if r.passed else 'FALHOU'}",
            extra={"context": {"layer": layer, "check": r.name, "passed": r.passed, **r.details}},
        )

    failed = [r for r in results if not r.passed]
    if failed and fail_fast:
        raise DataQualityError(
            f"{len(failed)} checagem(ns) de qualidade falharam na camada '{layer}': "
            + ", ".join(r.name for r in failed)
        )
    return results
