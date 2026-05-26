-- dbt/models/marts/revenue_kpis.sql
--
-- Core revenue KPI mart — this is what Power BI connects to.
-- Aggregates order data by product, category, and month.
-- Includes MoM growth calculation.

{{
    config(
        materialized  = 'table',
        schema        = 'marts',
        tags          = ['marts', 'revenue', 'power_bi'],
        cluster_by    = ['order_month', 'category'],
        post_hook     = "alter table {{ this }} cluster by (order_month, category)"
    )
}}

with orders as (

    select * from {{ ref('stg_orders') }}
    where not is_orphaned_order  -- exclude orders we couldn't match to a product

),

monthly_revenue as (

    select
        product_id,
        product_name,
        category,
        brand,
        order_month,

        sum(total_revenue)           as total_revenue,
        sum(quantity)                as total_units_sold,
        count(distinct order_id)     as order_count,
        avg(unit_price)              as avg_unit_price,
        avg(margin_pct)              as avg_margin_pct,

        -- revenue rank within each month (for Top 10 Products visual in Power BI)
        rank() over (
            partition by order_month
            order by sum(total_revenue) desc
        ) as revenue_rank

    from orders
    group by 1, 2, 3, 4, 5

),

with_mom_growth as (

    select
        curr.*,

        -- Month-over-Month revenue growth %
        -- null for first month (no prior period to compare)
        round(
            (
                (curr.total_revenue - lag(curr.total_revenue) over (
                    partition by curr.product_id
                    order by curr.order_month
                ))
                /
                nullif(lag(curr.total_revenue) over (
                    partition by curr.product_id
                    order by curr.order_month
                ), 0)
            ) * 100,
            2
        ) as mom_growth_pct,

        -- flag top 10 products per month for easy Power BI filtering
        case
            when curr.revenue_rank <= 10 then true
            else false
        end as is_top_10_product,

        current_timestamp() as dbt_updated_at

    from monthly_revenue curr

)

select * from with_mom_growth
order by order_month desc, revenue_rank asc
