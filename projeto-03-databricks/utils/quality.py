"""
utils/quality.py
~~~~~~~~~~~~~~~~
Funções reutilizáveis de qualidade de dados para o pipeline Olist.
Todas retornam o DataFrame original + levantam exceções configuráveis.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from typing import List, Optional


# ---------------------------------------------------------------------------
# Nulos críticos
# ---------------------------------------------------------------------------

def assert_no_nulls(df: DataFrame, columns: List[str], raise_on_fail: bool = True) -> DataFrame:
    """
    Verifica que as colunas listadas não contêm nulos.
    Se raise_on_fail=False, apenas loga o resultado sem interromper.
    """
    for col in columns:
        null_count = df.filter(F.col(col).isNull()).count()
        if null_count > 0:
            msg = f"[QUALITY] '{col}' tem {null_count} valor(es) nulo(s)."
            if raise_on_fail:
                raise ValueError(msg)
            else:
                print(f"WARN: {msg}")
    return df


# ---------------------------------------------------------------------------
# Unicidade
# ---------------------------------------------------------------------------

def assert_unique(df: DataFrame, columns: List[str], raise_on_fail: bool = True) -> DataFrame:
    """
    Verifica que a combinação de colunas é única (chave candidata).
    """
    total = df.count()
    distinct = df.select(columns).distinct().count()
    if total != distinct:
        msg = f"[QUALITY] Duplicatas encontradas em {columns}: {total - distinct} linha(s) extra(s)."
        if raise_on_fail:
            raise ValueError(msg)
        else:
            print(f"WARN: {msg}")
    return df


# ---------------------------------------------------------------------------
# Range numérico
# ---------------------------------------------------------------------------

def assert_range(
    df: DataFrame,
    column: str,
    min_val,
    max_val,
    raise_on_fail: bool = True,
) -> DataFrame:
    """
    Verifica que os valores de uma coluna numérica estão dentro de [min_val, max_val].
    """
    out_of_range = df.filter(
        (F.col(column) < min_val) | (F.col(column) > max_val)
    ).count()
    if out_of_range > 0:
        msg = f"[QUALITY] '{column}' tem {out_of_range} valor(es) fora de [{min_val}, {max_val}]."
        if raise_on_fail:
            raise ValueError(msg)
        else:
            print(f"WARN: {msg}")
    return df


# ---------------------------------------------------------------------------
# Valores permitidos (enum-like)
# ---------------------------------------------------------------------------

def assert_allowed_values(
    df: DataFrame,
    column: str,
    allowed: List,
    raise_on_fail: bool = True,
) -> DataFrame:
    """
    Verifica que todos os valores de uma coluna estão na lista permitida.
    """
    unexpected = df.filter(~F.col(column).isin(allowed)).count()
    if unexpected > 0:
        msg = f"[QUALITY] '{column}' tem {unexpected} valor(es) fora do domínio esperado: {allowed}."
        if raise_on_fail:
            raise ValueError(msg)
        else:
            print(f"WARN: {msg}")
    return df


# ---------------------------------------------------------------------------
# Deduplicação
# ---------------------------------------------------------------------------

def deduplicate(df: DataFrame, subset: Optional[List[str]] = None) -> DataFrame:
    """
    Remove linhas duplicadas. Se subset for informado, considera apenas essas colunas.
    Loga quantas linhas foram removidas.
    """
    before = df.count()
    df_dedup = df.dropDuplicates(subset=subset)
    after = df_dedup.count()
    removed = before - after
    if removed > 0:
        print(f"INFO: Deduplicação removeu {removed} linha(s) ({subset or 'todas as colunas'}).")
    return df_dedup


# ---------------------------------------------------------------------------
# Relatório de qualidade (summary)
# ---------------------------------------------------------------------------

def quality_report(df: DataFrame, table_name: str) -> None:
    """
    Imprime um relatório resumido: total de linhas, nulos por coluna, duplicatas.
    """
    total = df.count()
    print(f"\n{'='*60}")
    print(f"QUALITY REPORT: {table_name}")
    print(f"  Total de linhas : {total:,}")
    print(f"  Total de colunas: {len(df.columns)}")
    print(f"\n  Nulos por coluna:")
    null_counts = df.select(
        [F.count(F.when(F.col(c).isNull(), c)).alias(c) for c in df.columns]
    ).collect()[0].asDict()
    for col, cnt in null_counts.items():
        pct = (cnt / total * 100) if total > 0 else 0
        flag = " <<" if pct > 10 else ""
        print(f"    {col:<50} {cnt:>8,} ({pct:>5.1f}%){flag}")
    print(f"{'='*60}\n")
