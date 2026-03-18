/*
  Silver-to-Gold Aggregation (dbt model)
  ========================================

  This model builds the daily revenue summary from Silver transactions.
  It is designed for direct consumption by BI tools (Looker, Tableau, etc.).

  Materialisation: table (full refresh daily)
  Grain: one row per (transaction_date, product_category, currency, payment_method)

  Usage:
    dbt run --select silver_to_gold
*/

{{ config(
    materialized='table',
    partition_by={
        "field": "transaction_date",
        "data_type": "date",
        "granularity": "day"
    },
    cluster_by=['product_category', 'currency'],
    tags=['gold', 'kpi', 'revenue']
) }}

with silver_transactions as (

    select *
    from {{ ref('bronze_to_silver') }}
    where status = 'completed'

),

daily_metrics as (

    select
        -- Dimensions
        transaction_date,
        product_category,
        currency,
        payment_method,

        -- Volume metrics
        count(distinct transaction_id)              as transaction_count,
        count(distinct customer_id)                 as unique_customers,
        count(distinct merchant_id)                 as unique_merchants,

        -- Revenue metrics
        sum(amount)                                 as gross_revenue,
        sum(discount_amount)                        as total_discounts,
        sum(tax_amount)                             as total_tax,
        sum(net_amount)                             as net_revenue,

        -- Average metrics
        avg(amount)                                 as avg_transaction_amount,
        avg(net_amount)                             as avg_net_amount,

        -- Distribution metrics
        min(amount)                                 as min_transaction_amount,
        max(amount)                                 as max_transaction_amount,
        percentile_cont(0.5) within group (order by amount)
                                                    as median_transaction_amount,

        -- Period-over-period helpers
        sum(amount) - coalesce(
            lag(sum(amount)) over (
                partition by product_category, currency, payment_method
                order by transaction_date
            ), 0
        )                                           as revenue_change_from_prior_day,

        -- Build metadata
        current_timestamp()                         as _gold_built_at,
        '{{ invocation_id }}'                       as _dbt_invocation_id

    from silver_transactions
    group by
        transaction_date,
        product_category,
        currency,
        payment_method

),

with_running_totals as (

    select
        *,

        -- Running totals within category
        sum(net_revenue) over (
            partition by product_category, currency
            order by transaction_date
            rows between unbounded preceding and current row
        )                                           as cumulative_net_revenue,

        -- 7-day rolling average
        avg(net_revenue) over (
            partition by product_category, currency
            order by transaction_date
            rows between 6 preceding and current row
        )                                           as rolling_7d_avg_revenue,

        -- 30-day rolling average
        avg(net_revenue) over (
            partition by product_category, currency
            order by transaction_date
            rows between 29 preceding and current row
        )                                           as rolling_30d_avg_revenue

    from daily_metrics

)

select * from with_running_totals
