-- dbt/models/staging/stg_orders.sql
--
-- Staging model for raw orders from Snowflake Silver layer.
-- Cleans column names, casts types, and adds derived fields.
-- This is the single source of truth for orders in the dbt lineage.

{{
    config(
        materialized = 'view',
        schema       = 'staging',
        tags         = ['staging', 'orders']
    )
}}

with source as (

    select * from {{ source('retail_db', 'ORDERS_CLEAN') }}

),

renamed as (

    select
        order_id,
        customer_id,
        product_id,
        product_name,
        category,
        brand,

        -- cast and clean numeric fields
        cast(quantity    as integer) as quantity,
        cast(unit_price  as numeric(10, 2)) as unit_price,
        cast(total_revenue as numeric(12, 2)) as total_revenue,
        cast(avg_margin_pct as numeric(6, 2)) as margin_pct,

        -- date fields
        cast(order_date  as date)      as order_date,
        cast(order_month as date)      as order_month,
        cast(processed_at as timestamp) as processed_at,

        -- pipeline metadata
        pipeline_version,

        -- derived fields
        case
            when total_revenue >= 10000 then 'high_value'
            when total_revenue >= 1000  then 'mid_value'
            else 'low_value'
        end as order_tier,

        -- flag orders that are missing product info (join miss)
        case
            when product_name is null then true
            else false
        end as is_orphaned_order

    from source

    -- exclude obviously bad records — these should have been caught upstream
    -- but just in case something slips through
    where quantity    > 0
      and unit_price  > 0
      and total_revenue > 0

)

select * from renamed
