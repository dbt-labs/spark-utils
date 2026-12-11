{#
  dbt_utils.default__deduplicate uses a NATURAL JOIN, which drops rows on Spark
  when any column is NULL (NULL = NULL is unknown). Use QUALIFY instead, as
  dbt_utils.databricks__deduplicate does.

  QUALIFY is available on Databricks and on open-source Spark 4.2 and later
  (SPARK-31561). It is not available on earlier open-source Spark releases.
#}

{%- macro spark__deduplicate(relation, partition_by, order_by) -%}

    select *
    from {{ relation }}
    qualify
        row_number() over (
            partition by {{ partition_by }}
            order by {{ order_by }}
        ) = 1

{%- endmacro -%}
