SELECT
    CAST(STRFTIME(production_date, '%Y%m%d') AS INTEGER) AS date_key,
    production_date AS date,
    EXTRACT(YEAR FROM production_date) AS year,
    EXTRACT(MONTH FROM production_date) AS month,
    STRFTIME(production_date, '%Y-%m') AS year_month,
    STRFTIME(production_date, '%Y-W%V') AS year_week,
    STRFTIME(production_date, '%A') AS day_name,
    EXTRACT(DAYOFWEEK FROM production_date) IN (0, 6) AS is_weekend
FROM (
    SELECT DISTINCT production_date
    FROM {{ source('staging', 'fact_production') }}
)
