{#
  dbt_utils.default__deduplicate uses a NATURAL JOIN, which drops rows on Spark
  when any column is NULL (NULL = NULL is unknown). Open-source Spark added
  QUALIFY in 4.2 (SPARK-31561); Databricks SQL already has it. dbt-spark's
  session extra pins pyspark>=3.0,<4.0, so this shim uses a row_number()
  subquery and unpacks the original columns via struct(_inner.*) — no extra
  rn column, no join on nullable columns, and it accepts a CTE name or Relation.
#}

{%- macro spark__deduplicate(relation, partition_by, order_by) -%}

    select __dbt_deduplicate_col.*
    from (
        select
            struct(_inner.*) as __dbt_deduplicate_col,
            row_number() over (
                partition by {{ partition_by }}
                order by {{ order_by }}
            ) as __dbt_deduplicate_rn
        from {{ relation }} as _inner
    ) as __dbt_deduplicated
    where __dbt_deduplicate_rn = 1

{%- endmacro -%}
