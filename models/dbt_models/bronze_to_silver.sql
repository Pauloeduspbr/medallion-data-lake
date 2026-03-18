/*
  Bronze-to-Silver Transformation (dbt model)
  ============================================

  This model promotes raw Bronze data to the Silver layer by:
    1. Deduplicating on the primary key (keeping the latest ingestion)
    2. Casting columns to their canonical types
    3. Filtering out records that fail basic quality checks
    4. Adding Silver-layer metadata

  Materialisation: incremental (append-only with merge on PK)
  Grain: one row per transaction_id

  Usage:
    dbt run --select bronze_to_silver
*/

{{ config(
    materialized='incremental',
    unique_key='transaction_id',
    partition_by={
        "field": "transaction_date",
        "data_type": "date",
        "granularity": "day"
    },
    cluster_by=['customer_id', 'product_category'],
    tags=['silver', 'transactions']
) }}

with source as (

    select *
    from {{ source('bronze', 'raw_transactions') }}
    {% if is_incremental() %}
    where _ingestion_ts > (select max(_ingestion_ts) from {{ this }})
    {% endif %}

),

deduplicated as (

    -- Keep the most recent version of each transaction
    select
        *,
        row_number() over (
            partition by transaction_id
            order by _ingestion_ts desc
        ) as _row_num
    from source

),

cleaned as (

    select
        -- Primary key
        cast(transaction_id as varchar(64))             as transaction_id,

        -- Business columns with type casting
        cast(customer_id as varchar(64))                as customer_id,
        cast(amount as decimal(18, 2))                  as amount,
        cast(currency as varchar(3))                    as currency,
        cast(transaction_date as date)                  as transaction_date,
        cast(transaction_timestamp as timestamp)        as transaction_timestamp,
        cast(product_category as varchar(128))          as product_category,
        cast(merchant_id as varchar(64))                as merchant_id,
        cast(payment_method as varchar(32))             as payment_method,

        -- Status normalisation
        case
            when lower(trim(status)) in ('completed', 'complete', 'success')
                then 'completed'
            when lower(trim(status)) in ('pending', 'processing')
                then 'pending'
            when lower(trim(status)) in ('failed', 'failure', 'error')
                then 'failed'
            when lower(trim(status)) in ('refunded', 'reversed')
                then 'refunded'
            else 'unknown'
        end                                              as status,

        -- Null handling
        coalesce(cast(discount_amount as decimal(18, 2)), 0.00)
                                                         as discount_amount,
        coalesce(cast(tax_amount as decimal(18, 2)), 0.00)
                                                         as tax_amount,

        -- Computed columns
        cast(amount as decimal(18, 2))
            - coalesce(cast(discount_amount as decimal(18, 2)), 0.00)
            + coalesce(cast(tax_amount as decimal(18, 2)), 0.00)
                                                         as net_amount,

        -- Lineage
        _source_system,
        _ingestion_ts,
        _batch_id,
        current_timestamp()                              as _silver_promoted_at

    from deduplicated
    where _row_num = 1

),

quality_filtered as (

    -- Remove records that fail basic quality gates
    select *
    from cleaned
    where
        transaction_id is not null
        and customer_id is not null
        and amount is not null
        and amount > 0
        and transaction_date is not null
        and transaction_date <= current_date()      -- no future dates
        and currency is not null
        and length(currency) = 3                    -- ISO 4217

)

select * from quality_filtered
