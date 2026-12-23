SELECT
    ROW_NUMBER() OVER (ORDER BY module_type, production_line) AS module_key,
    module_type,
    production_line
FROM (
    SELECT DISTINCT module_type, production_line
    FROM {{ source('staging', 'fact_production') }}
)
