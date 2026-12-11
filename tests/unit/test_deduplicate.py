import pytest
from dbt.clients.jinja import MacroGenerator
from pyspark.sql import Row, SparkSession


# dbt_utils.default__deduplicate: NATURAL JOIN after a row_number CTE.
# Spark rejects a second WITH after an existing CTE, so the source is inlined.
DEFAULT_NATURAL_JOIN_NULL_SQL = """
with source as (
    select * from (
        values
            (1, 3, cast(null as int)),
            (1, 2, cast(null as int)),
            (1, 1, cast(null as int))
    ) as t(col1, col2, col3)
), row_numbered as (
    select
        _inner.*,
        row_number() over (
            partition by col1
            order by col2
        ) as rn
    from source as _inner
)
select
    distinct data.*
from source as data
natural join row_numbered
where row_numbered.rn = 1
"""


NULL_SOURCE_CTE = """
with source as (
    select * from (
        values
            (1, 3, cast(null as int)),
            (1, 2, cast(null as int)),
            (1, 1, cast(null as int))
    ) as t(col1, col2, col3)
)
"""

NON_NULL_SOURCE_CTE = """
with source as (
    select * from (
        values
            (1, 3, 10),
            (1, 2, 20),
            (1, 1, 30),
            (2, 9, 40),
            (2, 4, 50)
    ) as t(col1, col2, col3)
)
"""


def test_default_natural_join_drops_rows_when_a_column_is_null(
    spark_session: SparkSession,
) -> None:
    """Reproduce dbt_utils.default__deduplicate on Spark: NULL columns drop all rows."""
    rows = spark_session.sql(DEFAULT_NATURAL_JOIN_NULL_SQL).collect()
    assert rows == []


@pytest.mark.parametrize(
    "macro_generator",
    ["macro.spark_utils.spark__deduplicate"],
    indirect=True,
)
def test_spark_deduplicate_keeps_row_when_unrelated_column_is_null(
    spark_session: SparkSession, macro_generator: MacroGenerator
) -> None:
    """NULL in a column unrelated to partition_by/order_by must not drop the kept row."""
    dedupe_sql = macro_generator("source", "col1", "col2")
    result = spark_session.sql(NULL_SOURCE_CTE + dedupe_sql)

    assert result.columns == ["col1", "col2", "col3"]
    assert result.collect() == [Row(col1=1, col2=1, col3=None)]


@pytest.mark.parametrize(
    "macro_generator",
    ["macro.spark_utils.spark__deduplicate"],
    indirect=True,
)
def test_spark_deduplicate_non_null_rows(
    spark_session: SparkSession, macro_generator: MacroGenerator
) -> None:
    """Keep one row per partition, ordered by the order_by expression."""
    dedupe_sql = macro_generator("source", "col1", "col2")
    result = spark_session.sql(NON_NULL_SOURCE_CTE + dedupe_sql)

    assert result.columns == ["col1", "col2", "col3"]
    assert sorted(result.collect(), key=lambda r: r.col1) == [
        Row(col1=1, col2=1, col3=30),
        Row(col1=2, col2=4, col3=50),
    ]


@pytest.mark.parametrize(
    "macro_generator",
    ["macro.spark_utils.spark__deduplicate"],
    indirect=True,
)
def test_spark_deduplicate_accepts_cte_name(
    spark_session: SparkSession, macro_generator: MacroGenerator
) -> None:
    """dbt_utils.deduplicate accepts a CTE name string, not only a Relation."""
    dedupe_sql = macro_generator("source", "col1", "col2")
    assert "natural join" not in dedupe_sql.lower()

    sql = f"""
    with source as (
        select * from (
            values
                (1, 3, cast(null as int)),
                (1, 1, cast(null as int))
        ) as t(col1, col2, col3)
    )
    {dedupe_sql}
    """
    assert spark_session.sql(sql).collect() == [Row(col1=1, col2=1, col3=None)]
